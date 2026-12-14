package execution_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/application/execution"
	"github.com/PenHsuanWang/event-works/internal/domain"
)

func TestComputeBackoffCappedExponentialFullJitter(t *testing.T) {
	base := 1 * time.Second
	capDelay := 30 * time.Second

	// Full jitter ceiling checks with jitterUnit=1.0.
	wantCeilings := []time.Duration{
		1 * time.Second,
		2 * time.Second,
		4 * time.Second,
		8 * time.Second,
		16 * time.Second,
		30 * time.Second,
		30 * time.Second,
	}
	for i, want := range wantCeilings {
		got := execution.ComputeBackoff(base, capDelay, i+1, 1.0)
		if got != want {
			t.Fatalf("attempt %d: got %s, want %s", i+1, got, want)
		}
	}
	// Overflow safety on huge attempt number.
	if got := execution.ComputeBackoff(base, capDelay, 1000, 1.0); got != capDelay {
		t.Fatalf("attempt 1000 overflowed: got %s, want %s", got, capDelay)
	}
	// Zero jitter returns 0, half jitter returns half ceiling.
	if got := execution.ComputeBackoff(base, capDelay, 3, 0.0); got != 0 {
		t.Fatalf("zero jitter got %s, want 0", got)
	}
	if got := execution.ComputeBackoff(base, capDelay, 3, 0.5); got != 2*time.Second {
		t.Fatalf("half jitter got %s, want 2s", got)
	}
}

func TestExtractPartitionKeyAndCanonicalEventEnvelopePrecision(t *testing.T) {
	ctx := context.Background()
	rawResult := json.RawMessage(`{"entity_id":"demo-01","processed_value":9007199254740993}`)

	key, err := execution.ExtractPartitionKey(ctx, rawResult, "entity_id")
	if err != nil {
		t.Fatalf("ExtractPartitionKey failed: %v", err)
	}
	if string(key) != "demo-01" {
		t.Fatalf("key = %q, want demo-01", string(key))
	}

	// Negative partition key cases: missing, non-string, empty, oversized, case-variant.
	badKeys := []struct {
		name string
		raw  string
	}{
		{"missing", `{"other":"x"}`},
		{"case_variant", `{"ENTITY_ID":"x"}`},
		{"numeric", `{"entity_id":123}`},
		{"null", `{"entity_id":null}`},
		{"empty", `{"entity_id":""}`},
		{"oversized_257", `{"entity_id":"` + strings.Repeat("a", 257) + `"}`},
	}
	for _, tc := range badKeys {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := execution.ExtractPartitionKey(ctx, json.RawMessage(tc.raw), "entity_id"); !errors.Is(err, application.ErrInvalidInput) {
				t.Fatalf("%s: err = %v, want ErrInvalidInput", tc.name, err)
			}
		})
	}

	// Build canonical event and verify exact numeric fidelity > 2^53.
	pipe, _ := domain.ParsePipelineID("default-transform")
	rev, _ := domain.ParsePipelineRevision("1")
	procID, _ := domain.ParseProcessorID("transform")
	procVer, _ := domain.ParseProcessorVersion("1.0.0")
	procKey, _ := domain.NewProcessorKey(procID, procVer)
	snap, err := (application.PipelineRevisionSnapshot{
		Pipeline:               pipe,
		Revision:               rev,
		Processor:              procKey,
		InputSchemaID:          "in",
		InputSchemaBytes:       []byte(`{"type":"object"}`),
		OutputSchemaID:         "out",
		OutputSchemaBytes:      []byte(`{"type":"object"}`),
		EventType:              "data.processed",
		EventSchemaVersion:     "1.0",
		EventSource:            "event-works",
		Topic:                  "eventworks.data.processed",
		KeyField:               "entity_id",
		MaxProcessingAttempts:  3,
		ProcessingDeadline:     120 * time.Second,
		MaxPublicationAttempts: 3,
		PublicationDeadline:    120 * time.Second,
		MaxResultBytes:         131072,
		MaxEventValueBytes:     262144,
	}).Finalize()
	if err != nil {
		t.Fatalf("Finalize snapshot: %v", err)
	}

	evtID, _ := domain.ParseEventID("evt-001")
	jobID, _ := domain.ParseJobID("job-001")
	corrID, _ := application.ParseCorrelationID("corr-001")
	ts := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)

	evtBytes, err := execution.BuildCanonicalEventEnvelope(ctx, evtID, snap, jobID, corrID, rawResult, ts)
	if err != nil {
		t.Fatalf("BuildCanonicalEventEnvelope failed: %v", err)
	}
	if !strings.Contains(string(evtBytes), `"processed_value":9007199254740993`) {
		t.Fatalf("numeric precision lost in event envelope: %s", string(evtBytes))
	}
	if !strings.Contains(string(evtBytes), `"schema_version":"1.0"`) || !strings.Contains(string(evtBytes), `"source":"event-works"`) {
		t.Fatalf("canonical event metadata missing: %s", string(evtBytes))
	}

	// Enforce MaxEventValueBytes ceiling.
	smallSnap := snap
	smallSnap.MaxEventValueBytes = 64
	if _, err := execution.BuildCanonicalEventEnvelope(ctx, evtID, smallSnap, jobID, corrID, rawResult, ts); !errors.Is(err, application.ErrPayloadTooLarge) {
		t.Fatalf("oversized event err = %v, want ErrPayloadTooLarge", err)
	}
}
