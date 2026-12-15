package application_test

import (
	"errors"
	"testing"
	"time"

	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/domain"
)

func validSnapshotFixture(t *testing.T) application.PipelineRevisionSnapshot {
	t.Helper()
	pipe, _ := domain.ParsePipelineID("default-transform")
	rev, _ := domain.ParsePipelineRevision("1")
	procID, _ := domain.ParseProcessorID("transform")
	procVer, _ := domain.ParseProcessorVersion("1.0.0")
	key, _ := domain.NewProcessorKey(procID, procVer)

	snap := application.PipelineRevisionSnapshot{
		Pipeline:               pipe,
		Revision:               rev,
		Processor:              key,
		InputSchemaID:          "transform-input-v1",
		InputSchemaBytes:       []byte(`{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object"}`),
		OutputSchemaID:         "transform-output-v1",
		OutputSchemaBytes:      []byte(`{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object"}`),
		EventType:              "data.processed",
		EventSchemaVersion:     application.CanonicalEventSchemaVersion,
		EventSource:            application.CanonicalEventSource,
		Topic:                  "eventworks.data.processed",
		KeyField:               "entity_id",
		MaxProcessingAttempts:  3,
		ProcessingDeadline:     120 * time.Second,
		MaxPublicationAttempts: 3,
		PublicationDeadline:    120 * time.Second,
		MaxResultBytes:         131072,
		MaxEventValueBytes:     262144,
	}
	fin, err := snap.Finalize()
	if err != nil {
		t.Fatalf("Finalize valid snapshot: %v", err)
	}
	return fin
}

func TestPipelineRevisionSnapshotDigestAndValidation(t *testing.T) {
	s1 := validSnapshotFixture(t)
	s2 := validSnapshotFixture(t)
	if s1.Digest != s2.Digest {
		t.Fatalf("digest not deterministic: %s != %s", s1.Digest, s2.Digest)
	}
	if err := s1.Validate(); err != nil {
		t.Fatalf("Validate failed: %v", err)
	}

	// Mutating any semantic field without updating digest fails validation.
	tampered := s1.Clone()
	tampered.Topic = "other.topic"
	if err := tampered.Validate(); !errors.Is(err, application.ErrInvalidConfig) {
		t.Fatalf("tampered topic err = %v, want ErrInvalidConfig", err)
	}

	// Mutating raw schema bytes changes digest and fails stale schema digest.
	tamperedSchema := s1.Clone()
	tamperedSchema.InputSchemaBytes[0] = ' '
	if err := tamperedSchema.Validate(); !errors.Is(err, application.ErrInvalidConfig) {
		t.Fatalf("tampered schema err = %v, want ErrInvalidConfig", err)
	}

	// Invalid topic name rejected.
	badTopic := s1.Clone()
	badTopic.Topic = ".."
	if _, err := badTopic.Finalize(); !errors.Is(err, application.ErrInvalidConfig) {
		t.Fatalf("dotdot topic err = %v, want ErrInvalidConfig", err)
	}

	// Invalid source rejected.
	badSource := s1.Clone()
	badSource.EventSource = "attacker"
	if _, err := badSource.Finalize(); !errors.Is(err, application.ErrInvalidConfig) {
		t.Fatalf("bad source err = %v, want ErrInvalidConfig", err)
	}

	// Clone independence: mutating returned schema docs does not mutate snapshot.
	docs := s1.SchemaDocuments()
	docs[s1.InputSchemaID][0] = 'X'
	if s1.InputSchemaBytes[0] == 'X' {
		t.Fatal("SchemaDocuments aliased internal slice")
	}
}

func TestF09ActivationSetDigestAndClaimEligibilityValidation(t *testing.T) {
	s1 := validSnapshotFixture(t)
	s2Raw := s1.Clone()
	s2Raw.Pipeline, _ = domain.ParsePipelineID("second-pipeline")
	s2, err := s2Raw.Finalize()
	if err != nil {
		t.Fatal(err)
	}

	// Order-independent canonical digest over sorted entries.
	dA, err := application.ComputeActivationSetDigest([]application.PipelineActivationEntry{
		{Snapshot: s1, Enabled: true},
		{Snapshot: s2, Enabled: false},
	})
	if err != nil {
		t.Fatalf("ComputeActivationSetDigest order A: %v", err)
	}
	dB, err := application.ComputeActivationSetDigest([]application.PipelineActivationEntry{
		{Snapshot: s2, Enabled: false},
		{Snapshot: s1, Enabled: true},
	})
	if err != nil {
		t.Fatalf("ComputeActivationSetDigest order B: %v", err)
	}
	if dA != dB || len(dA) != 64 {
		t.Fatalf("activation-set digest not canonical: %q vs %q", dA, dB)
	}

	// Flipping enabled flag at the same revision MUST change the activation-set digest!
	dFlipped, err := application.ComputeActivationSetDigest([]application.PipelineActivationEntry{
		{Snapshot: s1, Enabled: false},
		{Snapshot: s2, Enabled: false},
	})
	if err != nil {
		t.Fatal(err)
	}
	if dFlipped == dA {
		t.Fatal("flipping enabled flag did not change activation-set digest")
	}

	// Duplicate pipeline or empty set rejected.
	if _, err := application.ComputeActivationSetDigest(nil); !errors.Is(err, application.ErrInvalidConfig) {
		t.Fatalf("empty activation set err = %v, want ErrInvalidConfig", err)
	}
	if _, err := application.ComputeActivationSetDigest([]application.PipelineActivationEntry{
		{Snapshot: s1, Enabled: true},
		{Snapshot: s1, Enabled: false},
	}); !errors.Is(err, application.ErrInvalidConfig) {
		t.Fatalf("duplicate pipeline activation set err = %v, want ErrInvalidConfig", err)
	}

	// Claim eligibility MUST fail closed when empty and reject contradictory AllowUnscopedForTest+list.
	if err := (application.JobClaimEligibility{}).Validate(); !errors.Is(err, application.ErrInvalidConfig) {
		t.Fatalf("empty JobClaimEligibility err = %v, want ErrInvalidConfig", err)
	}
	if err := (application.JobClaimEligibility{Processors: []domain.ProcessorKey{s1.Processor}, AllowUnscopedForTest: true}).Validate(); !errors.Is(err, application.ErrInvalidConfig) {
		t.Fatalf("contradictory JobClaimEligibility err = %v, want ErrInvalidConfig", err)
	}
	if err := (application.JobClaimEligibility{Processors: []domain.ProcessorKey{s1.Processor}}).Validate(); err != nil {
		t.Fatalf("valid JobClaimEligibility failed: %v", err)
	}

	if err := (application.PublicationClaimEligibility{}).Validate(); !errors.Is(err, application.ErrInvalidConfig) {
		t.Fatalf("empty PublicationClaimEligibility err = %v, want ErrInvalidConfig", err)
	}
	if err := (application.PublicationClaimEligibility{AllowedTopics: []string{"eventworks.test.v1"}, AllowUnscopedForTest: true}).Validate(); !errors.Is(err, application.ErrInvalidConfig) {
		t.Fatalf("contradictory PublicationClaimEligibility err = %v, want ErrInvalidConfig", err)
	}
	if err := (application.PublicationClaimEligibility{AllowedTopics: []string{"eventworks.test.v1"}}).Validate(); err != nil {
		t.Fatalf("valid PublicationClaimEligibility failed: %v", err)
	}
}
