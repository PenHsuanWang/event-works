package bootstrap_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/domain"
	"github.com/PenHsuanWang/event-works/internal/processor/passthrough"
	"github.com/PenHsuanWang/event-works/internal/processor/transform"
)

// customTestProcessor demonstrates Q-ARCH-05 / Q-ARCH-06: an independent processor
// implementation can be introduced and substituted through the application port
// without editing existing processors, domain, or runtime HTTP code.
type customTestProcessor struct {
	marker string
}

func (c *customTestProcessor) Process(ctx context.Context, input application.ProcessInput) (application.ProcessResult, error) {
	if err := ctx.Err(); err != nil {
		return application.ProcessResult{}, err
	}
	out, err := json.Marshal(map[string]string{
		"job_id": input.JobID().String(),
		"marker": c.marker,
	})
	if err != nil {
		return application.ProcessResult{}, err
	}
	return application.NewProcessResult(out, nil)
}

func TestBootstrapProcessorCompositionAndExtension(t *testing.T) {
	transformV2Key, err := domain.NewProcessorKey("transform", "2.0.0")
	if err != nil {
		t.Fatalf("NewProcessorKey(transform@2.0.0): %v", err)
	}
	customKey, err := domain.NewProcessorKey("custom-echo", "1.0.0")
	if err != nil {
		t.Fatalf("NewProcessorKey(custom-echo@1.0.0): %v", err)
	}

	reg, err := application.NewProcessorRegistry([]application.ProcessorRegistration{
		{Key: passthrough.Key(), Processor: passthrough.New()},
		{Key: transform.Key(), Processor: transform.New()},
		{Key: transformV2Key, Processor: &customTestProcessor{marker: "transform-v2"}},
		{Key: customKey, Processor: &customTestProcessor{marker: "custom-v1"}},
	})
	if err != nil {
		t.Fatalf("NewProcessorRegistry failed: %v", err)
	}
	if reg.Len() != 4 {
		t.Fatalf("Len() = %d, want 4", reg.Len())
	}

	jobID, _ := domain.ParseJobID("demo-job-01")
	pipeID, _ := domain.ParsePipelineID("demo-pipeline")
	pipeRev, _ := domain.ParsePipelineRevision("1")

	// Resolve and execute passthrough@1.0.0.
	ptRef, _ := domain.NewPipelineRef(pipeID, pipeRev, passthrough.Key())
	ptIn, err := application.NewProcessInput(jobID, ptRef, json.RawMessage(`{"entity_id":"demo-01","value":9007199254740993}`), nil)
	if err != nil {
		t.Fatalf("NewProcessInput(passthrough): %v", err)
	}
	ptProc, err := reg.Resolve(passthrough.Key())
	if err != nil {
		t.Fatalf("Resolve(passthrough): %v", err)
	}
	ptRes, err := ptProc.Process(context.Background(), ptIn)
	if err != nil {
		t.Fatalf("passthrough.Process: %v", err)
	}
	if string(ptRes.Data()) != `{"entity_id":"demo-01","value":9007199254740993}` {
		t.Fatalf("passthrough output = %s", string(ptRes.Data()))
	}

	// Resolve and execute transform@1.0.0.
	trRef, _ := domain.NewPipelineRef(pipeID, pipeRev, transform.Key())
	trIn, err := application.NewProcessInput(jobID, trRef, json.RawMessage(`{"entity_id":"demo-01","value":92.5}`), nil)
	if err != nil {
		t.Fatalf("NewProcessInput(transform): %v", err)
	}
	trProc, err := reg.Resolve(transform.Key())
	if err != nil {
		t.Fatalf("Resolve(transform): %v", err)
	}
	trRes, err := trProc.Process(context.Background(), trIn)
	if err != nil {
		t.Fatalf("transform.Process: %v", err)
	}
	if string(trRes.Data()) != `{"entity_id":"demo-01","processed_value":92.5}` {
		t.Fatalf("transform output = %s", string(trRes.Data()))
	}

	// Resolve and execute transform@2.0.0 and custom-echo@1.0.0 without touching v1 processors.
	v2Proc, err := reg.Resolve(transformV2Key)
	if err != nil {
		t.Fatalf("Resolve(transform@2.0.0): %v", err)
	}
	v2Res, err := v2Proc.Process(context.Background(), trIn)
	if err != nil {
		t.Fatalf("transform@2.0.0 Process: %v", err)
	}
	if string(v2Res.Data()) != `{"job_id":"demo-job-01","marker":"transform-v2"}` {
		t.Fatalf("transform@2.0.0 output = %s", string(v2Res.Data()))
	}

	// Duplicate registration rejected at composition boundary.
	if _, err := application.NewProcessorRegistry([]application.ProcessorRegistration{
		{Key: transform.Key(), Processor: transform.New()},
		{Key: transform.Key(), Processor: transform.New()},
	}); !errors.Is(err, application.ErrDuplicateProcessor) {
		t.Fatalf("duplicate registration err = %v, want ErrDuplicateProcessor", err)
	}

	// Unknown version rejected with no fallback.
	unknownKey, _ := domain.NewProcessorKey("transform", "3.0.0")
	if _, err := reg.Resolve(unknownKey); !errors.Is(err, application.ErrUnsupportedProcessor) {
		t.Fatalf("unknown version err = %v, want ErrUnsupportedProcessor", err)
	}
}

func TestBootstrapProcessorPortSubstitution(t *testing.T) {
	// Substitute the compiled transform processor with a test implementation at the port seam.
	reg, err := application.NewProcessorRegistry([]application.ProcessorRegistration{
		{Key: transform.Key(), Processor: &customTestProcessor{marker: "substituted"}},
	})
	if err != nil {
		t.Fatalf("NewProcessorRegistry: %v", err)
	}

	proc, err := reg.Resolve(transform.Key())
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	jobID, _ := domain.ParseJobID("demo-job-02")
	pipeID, _ := domain.ParsePipelineID("default-transform")
	pipeRev, _ := domain.ParsePipelineRevision("1")
	ref, _ := domain.NewPipelineRef(pipeID, pipeRev, transform.Key())
	in, err := application.NewProcessInput(jobID, ref, json.RawMessage(`{"entity_id":"demo-02","value":1}`), nil)
	if err != nil {
		t.Fatalf("NewProcessInput: %v", err)
	}
	res, err := proc.Process(context.Background(), in)
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	if string(res.Data()) != `{"job_id":"demo-job-02","marker":"substituted"}` {
		t.Fatalf("substituted output = %s", string(res.Data()))
	}
}
