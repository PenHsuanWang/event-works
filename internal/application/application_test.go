package application_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/domain"
)

type stubProcessor struct {
	tag string
}

func (s *stubProcessor) Process(ctx context.Context, in application.ProcessInput) (application.ProcessResult, error) {
	if err := ctx.Err(); err != nil {
		return application.ProcessResult{}, err
	}
	return application.NewProcessResult(in.Payload(), map[string]string{"tag": s.tag})
}

func mustKey(t *testing.T, id, version string) domain.ProcessorKey {
	t.Helper()
	pid, err := domain.ParseProcessorID(id)
	if err != nil {
		t.Fatalf("ParseProcessorID(%q): %v", id, err)
	}
	pv, err := domain.ParseProcessorVersion(version)
	if err != nil {
		t.Fatalf("ParseProcessorVersion(%q): %v", version, err)
	}
	k, err := domain.NewProcessorKey(pid, pv)
	if err != nil {
		t.Fatalf("NewProcessorKey: %v", err)
	}
	return k
}

func mustPipelineRef(t *testing.T, key domain.ProcessorKey) domain.PipelineRef {
	t.Helper()
	pid, _ := domain.ParsePipelineID("demo-pipeline")
	rev, _ := domain.ParsePipelineRevision("1")
	ref, err := domain.NewPipelineRef(pid, rev, key)
	if err != nil {
		t.Fatalf("NewPipelineRef: %v", err)
	}
	return ref
}

func TestValidateJSONObject(t *testing.T) {
	valid := []string{
		`{}`,
		`{"entity_id":"demo-01","value":92.5}`,
		`{"big":9007199254740993,"exp":1.23e-4,"nested":{"arr":[1,{"k":"v"}]}}`,
		" \t\r\n { \"a\" : 1 } \r\n\t ",
	}
	for _, raw := range valid {
		if err := application.ValidateJSONObject(context.Background(), []byte(raw)); err != nil {
			t.Fatalf("ValidateJSONObject(%q) unexpected error: %v", raw, err)
		}
		if !json.Valid([]byte(raw)) {
			t.Fatalf("valid test fixture %q rejected by stdlib json.Valid", raw)
		}
	}

	invalid := []struct {
		name string
		raw  []byte
	}{
		{"empty", nil},
		{"whitespace", []byte("   \t\r\n  ")},
		{"leading_vertical_tab", []byte("\v{}")},
		{"trailing_vertical_tab", []byte("{}\v")},
		{"leading_form_feed", []byte("\f{}")},
		{"trailing_form_feed", []byte("{}\f")},
		{"leading_nbsp", []byte("\u00a0{}")},
		{"trailing_nbsp", []byte("{}\u00a0")},
		{"leading_utf8_bom", []byte("\ufeff{}")},
		{"invalid_utf8", []byte("{\"a\":\"\xff\"}")},
		{"root_null", []byte("null")},
		{"root_number", []byte("123")},
		{"root_string", []byte(`"hello"`)},
		{"root_bool", []byte("true")},
		{"root_array", []byte(`[1,2,3]`)},
		{"trailing_object", []byte(`{}{}`)},
		{"trailing_scalar", []byte(`{} 1`)},
		{"trailing_garbage", []byte(`{} junk`)},
		{"truncated", []byte(`{"a":1`)},
		{"trailing_comma", []byte(`{"a":1,}`)},
		{"duplicate_root_key", []byte(`{"a":1,"a":2}`)},
		{"duplicate_escaped_key", []byte(`{"a":1,"\u0061":2}`)},
		{"duplicate_nested_key", []byte(`{"outer":{"x":1,"x":2}}`)},
		{"duplicate_in_array_object", []byte(`{"items":[{"k":1,"\u006b":2}]}`)},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			err := application.ValidateJSONObject(context.Background(), tc.raw)
			if !errors.Is(err, application.ErrInvalidInput) {
				t.Fatalf("ValidateJSONObject(%s) err = %v, want ErrInvalidInput", tc.name, err)
			}
		})
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := application.ValidateJSONObject(ctx, []byte(`{"a":1}`)); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled context err = %v, want context.Canceled", err)
	}

	// Ensure ProcessResult also rejects illegal non-JSON whitespace.
	for _, raw := range [][]byte{[]byte("\v{}"), []byte("{}\f"), []byte("\u00a0{}"), []byte("{}\u00a0")} {
		if _, err := application.NewProcessResult(raw, nil); !errors.Is(err, application.ErrInvalidInput) {
			t.Fatalf("NewProcessResult(%q) err = %v, want ErrInvalidInput", raw, err)
		}
	}
}

// cancelAfterPollsContext deterministically flips to context.Canceled on the N-th Err() call
// without timing-dependent sleeps, proving mid-operation cooperative cancellation propagation.
type cancelAfterPollsContext struct {
	context.Context
	limit int
	polls int
}

func (c *cancelAfterPollsContext) Err() error {
	c.polls++
	if c.polls >= c.limit {
		return context.Canceled
	}
	return nil
}

func TestContextCancellationPropagationInValidationAndResult(t *testing.T) {
	// Trigger cancellation during final check of ValidateJSONObject (poll #1 passes, poll #2 cancels).
	ctx := &cancelAfterPollsContext{Context: context.Background(), limit: 2}
	if err := application.ValidateJSONObject(ctx, []byte(`{"a":1}`)); !errors.Is(err, context.Canceled) {
		t.Fatalf("mid-validation cancel err = %v, want context.Canceled (polls=%d)", err, ctx.polls)
	}

	// Trigger cancellation inside NewProcessResultContext after entry check.
	ctxRes := &cancelAfterPollsContext{Context: context.Background(), limit: 2}
	if _, err := application.NewProcessResultContext(ctxRes, json.RawMessage(`{"a":1}`), nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("NewProcessResultContext mid-cancel err = %v, want context.Canceled (polls=%d)", err, ctxRes.polls)
	}
}

func makeNestedObjects(depth int) []byte {
	var buf bytes.Buffer
	for i := 0; i < depth; i++ {
		buf.WriteString(`{"a":`)
	}
	buf.WriteString(`1`)
	for i := 0; i < depth; i++ {
		buf.WriteByte('}')
	}
	return buf.Bytes()
}

func makeNestedEmptyObjects(depth int) []byte {
	var buf bytes.Buffer
	for i := 0; i < depth-1; i++ {
		buf.WriteString(`{"a":`)
	}
	buf.WriteString(`{}`)
	for i := 0; i < depth-1; i++ {
		buf.WriteByte('}')
	}
	return buf.Bytes()
}

func makeNestedArraysInObject(depth int) []byte {
	var buf bytes.Buffer
	buf.WriteString(`{"a":`)
	for i := 0; i < depth-1; i++ {
		buf.WriteByte('[')
	}
	buf.WriteString(`1`)
	for i := 0; i < depth-1; i++ {
		buf.WriteByte(']')
	}
	buf.WriteByte('}')
	return buf.Bytes()
}

func TestValidateJSONObjectDeepNestingConsistency(t *testing.T) {
	cases := []struct {
		name string
		raw  []byte
	}{
		{"objects_depth_9999", makeNestedObjects(9999)},
		{"objects_depth_10000", makeNestedObjects(10000)},
		{"objects_depth_10001", makeNestedObjects(10001)},
		{"objects_depth_10005", makeNestedObjects(10005)},
		{"empty_objects_depth_10000", makeNestedEmptyObjects(10000)},
		{"empty_objects_depth_10001", makeNestedEmptyObjects(10001)},
		{"arrays_depth_10000", makeNestedArraysInObject(10000)},
		{"arrays_depth_10001", makeNestedArraysInObject(10001)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stdlibValid := json.Valid(tc.raw)
			err := application.ValidateJSONObject(context.Background(), tc.raw)
			if stdlibValid && err != nil {
				t.Fatalf("%s: json.Valid=true but ValidateJSONObject returned %v", tc.name, err)
			}
			if !stdlibValid && !errors.Is(err, application.ErrInvalidInput) {
				t.Fatalf("%s: json.Valid=false but ValidateJSONObject returned %v (want ErrInvalidInput)", tc.name, err)
			}
		})
	}
}

func TestProcessInputAndResultImmutableOwnership(t *testing.T) {
	key := mustKey(t, "stub", "1.0.0")
	ref := mustPipelineRef(t, key)
	jobID, _ := domain.ParseJobID("demo-job-01")

	rawPayload := json.RawMessage(`{"entity_id":"demo-01","value":9007199254740993}`)
	meta := map[string]string{"correlation_id": "corr-1"}

	in, err := application.NewProcessInput(jobID, ref, rawPayload, meta)
	if err != nil {
		t.Fatalf("NewProcessInput: %v", err)
	}

	// Mutate caller's slice and map after construction.
	rawPayload[0] = 'X'
	meta["correlation_id"] = "tampered"

	gotPayload := in.Payload()
	if !bytes.Equal(gotPayload, []byte(`{"entity_id":"demo-01","value":9007199254740993}`)) {
		t.Fatalf("caller mutation leaked into ProcessInput payload: %s", string(gotPayload))
	}
	if in.Metadata()["correlation_id"] != "corr-1" {
		t.Fatalf("caller mutation leaked into ProcessInput metadata: %v", in.Metadata())
	}

	// Mutate returned copies from accessors.
	gotPayload[0] = 'Y'
	gotMeta := in.Metadata()
	gotMeta["correlation_id"] = "tampered-2"
	if in.Payload()[0] != '{' || in.Metadata()["correlation_id"] != "corr-1" {
		t.Fatal("accessor mutation leaked into ProcessInput")
	}

	// Same ownership checks for ProcessResult.
	rawOut := json.RawMessage(`{"processed_value":9007199254740993}`)
	resMeta := map[string]string{"k": "v"}
	res, err := application.NewProcessResult(rawOut, resMeta)
	if err != nil {
		t.Fatalf("NewProcessResult: %v", err)
	}
	rawOut[0] = 'Z'
	resMeta["k"] = "mutated"

	outCopy := res.Data()
	if !bytes.Equal(outCopy, []byte(`{"processed_value":9007199254740993}`)) {
		t.Fatalf("caller mutation leaked into ProcessResult data: %s", string(outCopy))
	}
	outCopy[0] = 'Q'
	if res.Data()[0] != '{' || res.Metadata()["k"] != "v" {
		t.Fatal("accessor mutation leaked into ProcessResult")
	}
}

func TestProcessorRegistryValidationAndResolution(t *testing.T) {
	k1 := mustKey(t, "transform", "1.0.0")
	k2 := mustKey(t, "transform", "2.0.0")
	k3 := mustKey(t, "passthrough", "1.0.0")
	kMissingVer := mustKey(t, "transform", "1.1.0")
	kMissingID := mustKey(t, "unknown", "1.0.0")

	// Reject invalid key.
	if _, err := application.NewProcessorRegistry([]application.ProcessorRegistration{
		{Key: domain.ProcessorKey{}, Processor: &stubProcessor{tag: "bad"}},
	}); !errors.Is(err, application.ErrInvalidRegistration) {
		t.Fatalf("invalid key err = %v, want ErrInvalidRegistration", err)
	}

	// Reject nil processor.
	if _, err := application.NewProcessorRegistry([]application.ProcessorRegistration{
		{Key: k1, Processor: nil},
	}); !errors.Is(err, application.ErrInvalidRegistration) {
		t.Fatalf("nil processor err = %v, want ErrInvalidRegistration", err)
	}

	// Reject typed-nil processor.
	var typedNil *stubProcessor
	if _, err := application.NewProcessorRegistry([]application.ProcessorRegistration{
		{Key: k1, Processor: typedNil},
	}); !errors.Is(err, application.ErrInvalidRegistration) {
		t.Fatalf("typed-nil processor err = %v, want ErrInvalidRegistration", err)
	}

	// Reject duplicate key.
	if _, err := application.NewProcessorRegistry([]application.ProcessorRegistration{
		{Key: k1, Processor: &stubProcessor{tag: "a"}},
		{Key: k1, Processor: &stubProcessor{tag: "b"}},
	}); !errors.Is(err, application.ErrDuplicateProcessor) {
		t.Fatalf("duplicate key err = %v, want ErrDuplicateProcessor", err)
	}

	// Valid multi-version registration and slice ownership isolation.
	regs := []application.ProcessorRegistration{
		{Key: k2, Processor: &stubProcessor{tag: "v2"}},
		{Key: k1, Processor: &stubProcessor{tag: "v1"}},
		{Key: k3, Processor: &stubProcessor{tag: "pt"}},
	}
	reg, err := application.NewProcessorRegistry(regs)
	if err != nil {
		t.Fatalf("NewProcessorRegistry: %v", err)
	}
	// Mutate caller slice after construction.
	regs[0].Processor = nil
	regs[1].Key = domain.ProcessorKey{}

	if reg.Len() != 3 {
		t.Fatalf("Len() = %d, want 3", reg.Len())
	}

	// Exact version resolution only (no fallback from 1.1.0 to 2.0.0).
	p1, err := reg.Resolve(k1)
	if err != nil {
		t.Fatalf("Resolve(k1): %v", err)
	}
	p2, err := reg.Resolve(k2)
	if err != nil {
		t.Fatalf("Resolve(k2): %v", err)
	}
	if p1 == p2 {
		t.Fatal("distinct versions resolved to same processor instance")
	}

	if _, err := reg.Resolve(kMissingVer); !errors.Is(err, application.ErrUnsupportedProcessor) {
		t.Fatalf("missing version err = %v, want ErrUnsupportedProcessor", err)
	}
	if _, err := reg.Resolve(kMissingID); !errors.Is(err, application.ErrUnsupportedProcessor) {
		t.Fatalf("missing id err = %v, want ErrUnsupportedProcessor", err)
	}
	if _, err := reg.Resolve(domain.ProcessorKey{}); !errors.Is(err, application.ErrInvalidInput) {
		t.Fatalf("zero key err = %v, want ErrInvalidInput", err)
	}

	// SupportedKeys returns a sorted defensive copy.
	keys := reg.SupportedKeys()
	if len(keys) != 3 || keys[0] != k3 || keys[1] != k1 || keys[2] != k2 {
		t.Fatalf("SupportedKeys() = %v, want sorted [%v %v %v]", keys, k3, k1, k2)
	}
	keys[0] = domain.ProcessorKey{}
	if reg.SupportedKeys()[0] != k3 {
		t.Fatal("SupportedKeys returned aliased slice")
	}
}

func TestProcessorRegistryConcurrentReads(t *testing.T) {
	k1 := mustKey(t, "transform", "1.0.0")
	k2 := mustKey(t, "passthrough", "1.0.0")
	reg, err := application.NewProcessorRegistry([]application.ProcessorRegistration{
		{Key: k1, Processor: &stubProcessor{tag: "t1"}},
		{Key: k2, Processor: &stubProcessor{tag: "p1"}},
	})
	if err != nil {
		t.Fatalf("NewProcessorRegistry: %v", err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			key := k1
			if i%2 == 0 {
				key = k2
			}
			for j := 0; j < 100; j++ {
				p, err := reg.Resolve(key)
				if err != nil || p == nil {
					t.Errorf("concurrent Resolve(%s) failed: %v", key, err)
					return
				}
				_ = reg.SupportedKeys()
			}
		}(i)
	}
	wg.Wait()
}
