package transform_test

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
	"github.com/PenHsuanWang/event-works/internal/processor/transform"
)

func mustInput(t *testing.T, raw []byte) application.ProcessInput {
	t.Helper()
	jobID, _ := domain.ParseJobID("demo-job-01")
	pipeID, _ := domain.ParsePipelineID("default-transform")
	rev, _ := domain.ParsePipelineRevision("1")
	ref, err := domain.NewPipelineRef(pipeID, rev, transform.Key())
	if err != nil {
		t.Fatalf("NewPipelineRef: %v", err)
	}
	in, err := application.NewProcessInput(jobID, ref, json.RawMessage(raw), map[string]string{"correlation_id": "corr-1"})
	if err != nil {
		t.Fatalf("NewProcessInput: %v", err)
	}
	return in
}

func TestTransformReferenceAndNumericFidelity(t *testing.T) {
	proc := transform.New()

	cases := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "reference_example",
			in:   `{"entity_id":"demo-01","value":92.5}`,
			want: `{"entity_id":"demo-01","processed_value":92.5}`,
		},
		{
			name: "rfc8259_whitespace",
			in:   " \t\r\n{\"entity_id\":\"demo-01\",\"value\":92.5}\r\n\t ",
			want: `{"entity_id":"demo-01","processed_value":92.5}`,
		},
		{
			name: "large_integer_precision",
			in:   `{"value":9007199254740993}`,
			want: `{"processed_value":9007199254740993}`,
		},
		{
			name: "negative_and_exponent",
			in:   `{"value":-1.234567890123456789e-10,"other":1e30}`,
			want: `{"other":1e30,"processed_value":-1.234567890123456789e-10}`,
		},
		{
			name: "nested_objects_and_arrays_preserved",
			in:   `{"z":{"nested_num":9007199254740993,"value":"inner-untouched"},"value":42,"arr":[1,9007199254740993,{"processed_value":true}]}`,
			want: `{"arr":[1,9007199254740993,{"processed_value":true}],"processed_value":42,"z":{"nested_num":9007199254740993,"value":"inner-untouched"}}`,
		},
		{
			name: "escaped_value_key",
			in:   `{"entity_id":"demo-01","\u0076alue":10}`,
			want: `{"entity_id":"demo-01","processed_value":10}`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := mustInput(t, []byte(tc.in))
			res, err := proc.Process(context.Background(), in)
			if err != nil {
				t.Fatalf("Process unexpected error: %v", err)
			}
			if string(res.Data()) != tc.want {
				t.Fatalf("Process output =\n%s\nwant:\n%s", string(res.Data()), tc.want)
			}
		})
	}
}

func TestTransformRejectsInvalidFieldSemantics(t *testing.T) {
	proc := transform.New()

	cases := []struct {
		name string
		in   string
	}{
		{"missing_value", `{"entity_id":"demo-01"}`},
		{"value_string", `{"entity_id":"demo-01","value":"92.5"}`},
		{"value_bool", `{"entity_id":"demo-01","value":true}`},
		{"value_null", `{"entity_id":"demo-01","value":null}`},
		{"value_object", `{"entity_id":"demo-01","value":{"n":1}}`},
		{"value_array", `{"entity_id":"demo-01","value":[1]}`},
		{"collision_processed_value", `{"entity_id":"demo-01","value":1,"processed_value":2}`},
		{"collision_escaped_processed_value", `{"entity_id":"demo-01","value":1,"processed_\u0076alue":2}`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			in := mustInput(t, []byte(tc.in))
			if _, err := proc.Process(context.Background(), in); !errors.Is(err, application.ErrInvalidInput) {
				t.Fatalf("Process(%s) err = %v, want ErrInvalidInput", tc.name, err)
			}
		})
	}

	// Zero-value ProcessInput rejected.
	if _, err := proc.Process(context.Background(), application.ProcessInput{}); !errors.Is(err, application.ErrInvalidInput) {
		t.Fatalf("zero ProcessInput err = %v, want ErrInvalidInput", err)
	}

	// Identical strict whitespace rejection at transform input boundary.
	jobID, _ := domain.ParseJobID("demo-job-01")
	pipeID, _ := domain.ParsePipelineID("default-transform")
	rev, _ := domain.ParsePipelineRevision("1")
	ref, _ := domain.NewPipelineRef(pipeID, rev, transform.Key())
	for _, raw := range [][]byte{
		[]byte("\v{\"value\":1}"),
		[]byte("{\"value\":1}\v"),
		[]byte("\f{\"value\":1}"),
		[]byte("{\"value\":1}\f"),
		[]byte("\u00a0{\"value\":1}"),
		[]byte("{\"value\":1}\u00a0"),
	} {
		if _, err := application.NewProcessInput(jobID, ref, raw, nil); !errors.Is(err, application.ErrInvalidInput) {
			t.Fatalf("NewProcessInput(%q) err = %v, want ErrInvalidInput", raw, err)
		}
	}
}

func TestTransformMutableOwnershipCancellationAndConcurrency(t *testing.T) {
	proc := transform.New()
	in := mustInput(t, []byte(`{"entity_id":"demo-01","value":9007199254740993}`))

	res1, err := proc.Process(context.Background(), in)
	if err != nil {
		t.Fatalf("Process #1: %v", err)
	}
	b := res1.Data()
	b[0] = 'X'
	if in.Payload()[0] != '{' {
		t.Fatal("mutating result altered ProcessInput")
	}

	// Context cancellation.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := proc.Process(ctx, in); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Process err = %v, want context.Canceled", err)
	}

	// Mid-processing cooperative cancellation propagates into marshal/result construction.
	midCtx := &cancelAfterPollsCtx{Context: context.Background(), limit: 6}
	if _, err := proc.Process(midCtx, in); !errors.Is(err, context.Canceled) {
		t.Fatalf("mid-processing cancel err = %v, want context.Canceled (polls=%d)", err, midCtx.polls)
	}

	// Concurrent deterministic execution.
	want := []byte(`{"entity_id":"demo-01","processed_value":9007199254740993}`)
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
				if !bytes.Equal(res.Data(), want) {
					t.Errorf("unexpected output: %s", string(res.Data()))
					return
				}
			}
		}()
	}
	wg.Wait()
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

func FuzzTransformProcess(f *testing.F) {
	f.Add([]byte(`{"entity_id":"demo-01","value":92.5}`))
	f.Add([]byte("\v{\"value\":1}"))
	f.Add([]byte("{\"value\":1}\f"))
	f.Add([]byte("\u00a0{\"value\":1}"))
	f.Add([]byte(`{"value":9007199254740993}`))
	f.Add([]byte(`{"value":"not-a-number"}`))
	f.Add([]byte(`{"value":1,"processed_value":2}`))
	f.Add([]byte(`{"a":1,"\u0061":2}`))

	proc := transform.New()
	jobID, _ := domain.ParseJobID("fuzz-job-01")
	pipeID, _ := domain.ParsePipelineID("fuzz-transform")
	rev, _ := domain.ParsePipelineRevision("1")
	ref, _ := domain.NewPipelineRef(pipeID, rev, transform.Key())

	f.Fuzz(func(t *testing.T, raw []byte) {
		in, err := application.NewProcessInput(jobID, ref, raw, nil)
		if err != nil {
			return
		}
		// Independent stdlib JSON syntax and UTF-8 oracle on accepted input.
		if !json.Valid(raw) {
			t.Fatalf("validator accepted raw bytes rejected by stdlib json.Valid: %q", raw)
		}
		if !utf8.Valid(raw) {
			t.Fatalf("validator accepted non-UTF-8 raw bytes: %q", raw)
		}
		res, err := proc.Process(context.Background(), in)
		if err != nil {
			return
		}
		// Independent stdlib JSON syntax oracle on output in addition to domain validator.
		if !json.Valid(res.Data()) || !utf8.Valid(res.Data()) {
			t.Fatalf("transform output failed independent json.Valid/utf8.Valid oracle: %q", res.Data())
		}
		if err := application.ValidateJSONObject(context.Background(), res.Data()); err != nil {
			t.Fatalf("transform produced invalid JSON object: %v", err)
		}
	})
}
