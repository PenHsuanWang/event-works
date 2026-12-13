package passthrough_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"unicode/utf8"

	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/domain"
	"github.com/PenHsuanWang/event-works/internal/processor/passthrough"
)

func mustInput(t *testing.T, raw []byte) application.ProcessInput {
	t.Helper()
	jobID, _ := domain.ParseJobID("demo-job-01")
	pipeID, _ := domain.ParsePipelineID("default-passthrough")
	rev, _ := domain.ParsePipelineRevision("1")
	ref, err := domain.NewPipelineRef(pipeID, rev, passthrough.Key())
	if err != nil {
		t.Fatalf("NewPipelineRef: %v", err)
	}
	in, err := application.NewProcessInput(jobID, ref, json.RawMessage(raw), map[string]string{"correlation_id": "corr-1"})
	if err != nil {
		t.Fatalf("NewProcessInput: %v", err)
	}
	return in
}

func TestPassThroughValidPayloadsAndNumericFidelity(t *testing.T) {
	proc := passthrough.New()

	cases := []struct {
		name string
		raw  string
	}{
		{"empty_object", `{}`},
		{"rfc8259_whitespace", " \t\r\n{\"entity_id\":\"demo-01\",\"value\":92.5}\r\n\t "},
		{"simple_object", `{"entity_id":"demo-01","value":92.5}`},
		{"large_integer_precision", `{"value":9007199254740993}`},
		{"decimals_and_exponents", `{"dec":0.12345678901234567890,"exp":1.5e-12,"neg":-9007199254740995}`},
		{"nested_objects_and_arrays", `{"entity_id":"demo-02","nested":{"arr":[1,9007199254740993,{"deep":true}]}}`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := mustInput(t, []byte(tc.raw))
			res, err := proc.Process(context.Background(), in)
			if err != nil {
				t.Fatalf("Process unexpected error: %v", err)
			}
			if !bytes.Equal(res.Data(), []byte(tc.raw)) {
				t.Fatalf("Process output = %s, want exact %s", string(res.Data()), tc.raw)
			}
		})
	}
}

func TestPassThroughInvalidInputs(t *testing.T) {
	proc := passthrough.New()

	// Zero-value ProcessInput has empty payload and must be rejected.
	if _, err := proc.Process(context.Background(), application.ProcessInput{}); !errors.Is(err, application.ErrInvalidInput) {
		t.Fatalf("zero ProcessInput err = %v, want ErrInvalidInput", err)
	}

	// Verify boundary validation rejects invalid payloads before and inside processor contract.
	invalidPayloads := []struct {
		name string
		raw  []byte
	}{
		{"empty", nil},
		{"leading_vertical_tab", []byte("\v{}")},
		{"trailing_vertical_tab", []byte("{}\v")},
		{"leading_form_feed", []byte("\f{}")},
		{"trailing_form_feed", []byte("{}\f")},
		{"leading_nbsp", []byte("\u00a0{}")},
		{"trailing_nbsp", []byte("{}\u00a0")},
		{"invalid_json", []byte(`{"a":`)},
		{"invalid_utf8", []byte("{\"a\":\"\xff\"}")},
		{"root_null", []byte(`null`)},
		{"root_scalar", []byte(`42`)},
		{"root_array", []byte(`[1,2]`)},
		{"trailing_token", []byte(`{}{}`)},
		{"duplicate_root_key", []byte(`{"a":1,"a":2}`)},
		{"duplicate_nested_key", []byte(`{"a":{"b":1,"b":2}}`)},
		{"duplicate_escaped_key", []byte(`{"a":1,"\u0061":2}`)},
	}

	jobID, _ := domain.ParseJobID("demo-job-01")
	pipeID, _ := domain.ParsePipelineID("default-passthrough")
	rev, _ := domain.ParsePipelineRevision("1")
	ref, _ := domain.NewPipelineRef(pipeID, rev, passthrough.Key())

	for _, tc := range invalidPayloads {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := application.NewProcessInput(jobID, ref, tc.raw, nil); !errors.Is(err, application.ErrInvalidInput) {
				t.Fatalf("NewProcessInput(%s) err = %v, want ErrInvalidInput", tc.name, err)
			}
		})
	}
}

func TestPassThroughMutableOwnershipAndCancellation(t *testing.T) {
	proc := passthrough.New()
	in := mustInput(t, []byte(`{"entity_id":"demo-01","value":9007199254740993}`))

	res1, err := proc.Process(context.Background(), in)
	if err != nil {
		t.Fatalf("Process #1: %v", err)
	}
	data1 := res1.Data()
	data1[0] = 'X'

	// Mutating result #1 must not alter input or result #2.
	if in.Payload()[0] != '{' {
		t.Fatal("mutating result altered ProcessInput")
	}
	res2, err := proc.Process(context.Background(), in)
	if err != nil {
		t.Fatalf("Process #2: %v", err)
	}
	if !bytes.Equal(res2.Data(), []byte(`{"entity_id":"demo-01","value":9007199254740993}`)) {
		t.Fatalf("Process #2 output corrupted: %s", string(res2.Data()))
	}

	// Context cancellation must not be hidden.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := proc.Process(ctx, in); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Process err = %v, want context.Canceled", err)
	}

	// Mid-processing cooperative cancellation propagates through NewProcessResultContext.
	midCtx := &cancelAfterPollsCtx{Context: context.Background(), limit: 5}
	if _, err := proc.Process(midCtx, in); !errors.Is(err, context.Canceled) {
		t.Fatalf("mid-processing cancel err = %v, want context.Canceled (polls=%d)", err, midCtx.polls)
	}
}

type cancelAfterPollsCtx struct {
	context.Context
	limit int
	polls int
}

func (c *cancelAfterPollsCtx) Err() error {
	c.polls++
	if c.polls >= c.limit {
		return context.Canceled
	}
	return nil
}

func TestPassThroughConcurrency(t *testing.T) {
	proc := passthrough.New()
	in := mustInput(t, []byte(`{"entity_id":"demo-01","value":9007199254740993}`))

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				res, err := proc.Process(context.Background(), in)
				if err != nil {
					t.Errorf("concurrent Process error: %v", err)
					return
				}
				if !bytes.Equal(res.Data(), []byte(`{"entity_id":"demo-01","value":9007199254740993}`)) {
					t.Errorf("unexpected output: %s", string(res.Data()))
					return
				}
			}
		}()
	}
	wg.Wait()
}

func FuzzPassThroughValidation(f *testing.F) {
	f.Add([]byte(`{}`))
	f.Add([]byte("\v{}"))
	f.Add([]byte("{}\f"))
	f.Add([]byte("\u00a0{}"))
	f.Add([]byte(`{"entity_id":"demo-01","value":9007199254740993}`))
	f.Add([]byte(`{"a":1,"\u0061":2}`))
	f.Add([]byte(`[]`))
	f.Add([]byte(`{"a":1}{}`))

	proc := passthrough.New()
	jobID, _ := domain.ParseJobID("fuzz-job-01")
	pipeID, _ := domain.ParsePipelineID("fuzz-passthrough")
	rev, _ := domain.ParsePipelineRevision("1")
	ref, _ := domain.NewPipelineRef(pipeID, rev, passthrough.Key())

	f.Fuzz(func(t *testing.T, raw []byte) {
		in, err := application.NewProcessInput(jobID, ref, raw, nil)
		if err != nil {
			return
		}
		// Independent stdlib JSON syntax and UTF-8 oracle.
		if !json.Valid(raw) {
			t.Fatalf("validator accepted raw bytes rejected by stdlib json.Valid: %q", raw)
		}
		if !utf8.Valid(raw) {
			t.Fatalf("validator accepted non-UTF-8 raw bytes: %q", raw)
		}
		res, err := proc.Process(context.Background(), in)
		if err != nil {
			t.Fatalf("Process failed on validated input: %v", err)
		}
		if !json.Valid(res.Data()) || !utf8.Valid(res.Data()) {
			t.Fatalf("passthrough output failed independent json.Valid/utf8.Valid oracle: %q", res.Data())
		}
		if !bytes.Equal(res.Data(), raw) {
			t.Fatalf("passthrough altered payload")
		}
	})
}
