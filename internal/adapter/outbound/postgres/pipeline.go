package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/domain"
)

var (
	_ application.PipelineStore            = (*Store)(nil)
	_ application.PipelineActivationSyncer = (*Store)(nil)
)

// PutRevision persists an immutable pipeline revision snapshot.
// Re-putting the exact same (pipeline_id, revision) with an identical digest is
// idempotent; a conflicting digest for an existing revision returns ErrRevisionConflict.
func (s *Store) PutRevision(ctx context.Context, snap application.PipelineRevisionSnapshot) error {
	if err := snap.Validate(); err != nil {
		return err
	}
	addMap := make(map[string]string, len(snap.AdditionalSchemas))
	for k, v := range snap.AdditionalSchemas {
		addMap[k] = string(v)
	}
	addJSON, err := json.Marshal(addMap)
	if err != nil {
		return fmt.Errorf("marshal additional_schemas: %w", application.ErrInvalidConfig)
	}

	return s.runInTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			INSERT INTO eventworks.pipeline_revisions (
				pipeline_id, revision, digest,
				processor_id, processor_version,
				input_schema_id, input_schema_digest, input_schema_bytes,
				output_schema_id, output_schema_digest, output_schema_bytes,
				additional_schemas,
				event_type, event_schema_version, event_source,
				topic, key_field,
				max_processing_attempts, processing_deadline_seconds,
				max_publication_attempts, publication_deadline_seconds,
				max_result_bytes, max_event_value_bytes
			) VALUES (
				$1, $2, $3,
				$4, $5,
				$6, $7, $8,
				$9, $10, $11,
				$12,
				$13, $14, $15,
				$16, $17,
				$18, $19,
				$20, $21,
				$22, $23
			)
			ON CONFLICT (pipeline_id, revision) DO NOTHING`,
			snap.Pipeline.String(),
			snap.Revision.String(),
			snap.Digest,
			snap.Processor.ID().String(),
			snap.Processor.Version().String(),
			snap.InputSchemaID,
			snap.InputSchemaDigest,
			snap.InputSchemaBytes,
			snap.OutputSchemaID,
			snap.OutputSchemaDigest,
			snap.OutputSchemaBytes,
			addJSON,
			snap.EventType,
			snap.EventSchemaVersion,
			snap.EventSource,
			snap.Topic,
			snap.KeyField,
			snap.MaxProcessingAttempts,
			int(snap.ProcessingDeadline/time.Second),
			snap.MaxPublicationAttempts,
			int(snap.PublicationDeadline/time.Second),
			snap.MaxResultBytes,
			snap.MaxEventValueBytes,
		)
		if err != nil {
			return err
		}

		var storedDigest string
		if err := tx.QueryRow(ctx,
			`SELECT digest FROM eventworks.pipeline_revisions WHERE pipeline_id = $1 AND revision = $2`,
			snap.Pipeline.String(), snap.Revision.String(),
		).Scan(&storedDigest); err != nil {
			return err
		}
		if storedDigest != snap.Digest {
			return fmt.Errorf("pipeline %s revision %s digest conflict: %w",
				snap.Pipeline, snap.Revision, application.ErrRevisionConflict)
		}
		return nil
	})
}

// SetActivation updates the mutable active revision and enabled state for a
// pipeline without modifying any stored PipelineRevisionSnapshot.
func (s *Store) SetActivation(ctx context.Context, act application.PipelineActivation) error {
	if err := act.Pipeline.Validate(); err != nil {
		return fmt.Errorf("pipeline id: %w", application.ErrInvalidConfig)
	}
	if err := act.ActiveRevision.Validate(); err != nil {
		return fmt.Errorf("active revision: %w", application.ErrInvalidConfig)
	}
	return s.runInTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		var exists bool
		if err := tx.QueryRow(ctx,
			`SELECT EXISTS(SELECT 1 FROM eventworks.pipeline_revisions WHERE pipeline_id = $1 AND revision = $2)`,
			act.Pipeline.String(), act.ActiveRevision.String(),
		).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			return fmt.Errorf("cannot activate missing revision %s/%s: %w",
				act.Pipeline, act.ActiveRevision, application.ErrNotFound)
		}
		_, err := tx.Exec(ctx, `
			INSERT INTO eventworks.pipeline_activations (pipeline_id, active_revision, enabled, updated_at)
			VALUES ($1, $2, $3, clock_timestamp())
			ON CONFLICT (pipeline_id) DO UPDATE
			SET active_revision = EXCLUDED.active_revision,
				enabled = EXCLUDED.enabled,
				updated_at = clock_timestamp()`,
			act.Pipeline.String(), act.ActiveRevision.String(), act.Enabled,
		)
		return err
	})
}

// SyncPipelineActivations atomically registers all immutable pipeline revision
// snapshots and publishes governed mutable activation pointers inside a single
// PostgreSQL transaction (F01):
//   - Validates every snapshot before touching the database.
//   - Sorts entries deterministically by pipeline_id to prevent lock-order inversions.
//   - Locks all existing pipeline_activations rows first (FOR UPDATE ORDER BY pipeline_id).
//   - Inserts all immutable snapshots (rejecting digest conflicts with ErrRevisionConflict).
//   - Refuses to silently revert an already-active pipeline to an older historical
//     revision (target created_at < active created_at) unless AllowRevisionRollback is true.
//   - Disables any previously enabled pipeline removed from req.Entries while retaining
//     its historical immutable revisions and accepted jobs for authorized historical replay.
func (s *Store) SyncPipelineActivations(ctx context.Context, req application.PipelineActivationSyncRequest) error {
	if len(req.Entries) == 0 {
		return fmt.Errorf("SyncPipelineActivations requires at least one pipeline entry: %w", application.ErrInvalidConfig)
	}
	entries := make([]application.PipelineActivationEntry, len(req.Entries))
	seen := make(map[domain.PipelineID]struct{}, len(req.Entries))
	for i, e := range req.Entries {
		if err := e.Snapshot.Validate(); err != nil {
			return fmt.Errorf("entries[%d]: %w", i, err)
		}
		if _, dup := seen[e.Snapshot.Pipeline]; dup {
			return fmt.Errorf("duplicate pipeline %q in SyncPipelineActivations: %w", e.Snapshot.Pipeline, application.ErrInvalidConfig)
		}
		seen[e.Snapshot.Pipeline] = struct{}{}
		entries[i] = application.PipelineActivationEntry{
			Snapshot: e.Snapshot.Clone(),
			Enabled:  e.Enabled,
		}
	}
	slices.SortFunc(entries, func(a, b application.PipelineActivationEntry) int {
		return strings.Compare(a.Snapshot.Pipeline.String(), b.Snapshot.Pipeline.String())
	})

	return s.runInTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		// 1. Lock all existing pipeline_activations rows in deterministic pipeline_id order.
		// Global lock order: pipeline_activations (no capacity/jobs locks needed here).
		type existingAct struct {
			activeRev        string
			enabled          bool
			activeRevCreated time.Time
		}
		existing := make(map[string]existingAct)
		rows, err := tx.Query(ctx, `
			SELECT pa.pipeline_id, pa.active_revision, pa.enabled, pr.created_at
			FROM eventworks.pipeline_activations pa
			JOIN eventworks.pipeline_revisions pr
			  ON pr.pipeline_id = pa.pipeline_id AND pr.revision = pa.active_revision
			ORDER BY pa.pipeline_id ASC
			FOR UPDATE OF pa`)
		if err != nil {
			return err
		}
		for rows.Next() {
			var pid string
			var ea existingAct
			if err := rows.Scan(&pid, &ea.activeRev, &ea.enabled, &ea.activeRevCreated); err != nil {
				rows.Close()
				return err
			}
			existing[pid] = ea
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()

		// 2. Register all immutable snapshots and verify digests + monotonic rollback guard
		// BEFORE mutating any pipeline_activations pointer.
		for _, e := range entries {
			snap := e.Snapshot
			addMap := make(map[string]string, len(snap.AdditionalSchemas))
			for k, v := range snap.AdditionalSchemas {
				addMap[k] = string(v)
			}
			addJSON, err := json.Marshal(addMap)
			if err != nil {
				return fmt.Errorf("marshal additional_schemas: %w", application.ErrInvalidConfig)
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO eventworks.pipeline_revisions (
					pipeline_id, revision, digest,
					processor_id, processor_version,
					input_schema_id, input_schema_digest, input_schema_bytes,
					output_schema_id, output_schema_digest, output_schema_bytes,
					additional_schemas,
					event_type, event_schema_version, event_source,
					topic, key_field,
					max_processing_attempts, processing_deadline_seconds,
					max_publication_attempts, publication_deadline_seconds,
					max_result_bytes, max_event_value_bytes
				) VALUES (
					$1, $2, $3,
					$4, $5,
					$6, $7, $8,
					$9, $10, $11,
					$12,
					$13, $14, $15,
					$16, $17,
					$18, $19,
					$20, $21,
					$22, $23
				)
				ON CONFLICT (pipeline_id, revision) DO NOTHING`,
				snap.Pipeline.String(),
				snap.Revision.String(),
				snap.Digest,
				snap.Processor.ID().String(),
				snap.Processor.Version().String(),
				snap.InputSchemaID,
				snap.InputSchemaDigest,
				snap.InputSchemaBytes,
				snap.OutputSchemaID,
				snap.OutputSchemaDigest,
				snap.OutputSchemaBytes,
				addJSON,
				snap.EventType,
				snap.EventSchemaVersion,
				snap.EventSource,
				snap.Topic,
				snap.KeyField,
				snap.MaxProcessingAttempts,
				int(snap.ProcessingDeadline/time.Second),
				snap.MaxPublicationAttempts,
				int(snap.PublicationDeadline/time.Second),
				snap.MaxResultBytes,
				snap.MaxEventValueBytes,
			); err != nil {
				return err
			}

			var storedDigest string
			var targetCreated time.Time
			if err := tx.QueryRow(ctx,
				`SELECT digest, created_at FROM eventworks.pipeline_revisions WHERE pipeline_id = $1 AND revision = $2`,
				snap.Pipeline.String(), snap.Revision.String(),
			).Scan(&storedDigest, &targetCreated); err != nil {
				return err
			}
			if storedDigest != snap.Digest {
				return fmt.Errorf("pipeline %s revision %s digest conflict: %w",
					snap.Pipeline, snap.Revision, application.ErrRevisionConflict)
			}

			if cur, hasCur := existing[snap.Pipeline.String()]; hasCur && cur.activeRev != snap.Revision.String() {
				if !req.AllowRevisionRollback && targetCreated.Before(cur.activeRevCreated) {
					return fmt.Errorf("refusing silent rollback of pipeline %s from active revision %s to older revision %s: %w",
						snap.Pipeline, cur.activeRev, snap.Revision, application.ErrRevisionConflict)
				}
			}
		}

		// 3. Atomically publish all configured activations.
		for _, e := range entries {
			if _, err := tx.Exec(ctx, `
				INSERT INTO eventworks.pipeline_activations (pipeline_id, active_revision, enabled, updated_at)
				VALUES ($1, $2, $3, clock_timestamp())
				ON CONFLICT (pipeline_id) DO UPDATE
				SET active_revision = EXCLUDED.active_revision,
				    enabled = EXCLUDED.enabled,
				    updated_at = clock_timestamp()`,
				e.Snapshot.Pipeline.String(), e.Snapshot.Revision.String(), e.Enabled,
			); err != nil {
				return err
			}
		}

		// 4. Disable any previously active pipeline removed from current configuration
		// while preserving its immutable revisions and accepted jobs for historical replay.
		for pid, cur := range existing {
			if !cur.enabled {
				continue
			}
			id, err := domain.ParsePipelineID(pid)
			if err == nil {
				if _, kept := seen[id]; kept {
					continue
				}
			}
			if _, err := tx.Exec(ctx, `
				UPDATE eventworks.pipeline_activations
				   SET enabled = FALSE,
				       updated_at = clock_timestamp()
				 WHERE pipeline_id = $1`,
				pid,
			); err != nil {
				return err
			}
		}
		return nil
	})
}

// GetRevision retrieves an immutable pipeline revision snapshot and verifies its stored digest.
func (s *Store) GetRevision(ctx context.Context, pipeline domain.PipelineID, revision domain.PipelineRevision) (application.PipelineRevisionSnapshot, error) {
	if err := pipeline.Validate(); err != nil {
		return application.PipelineRevisionSnapshot{}, fmt.Errorf("pipeline id: %w", application.ErrInvalidInput)
	}
	if err := revision.Validate(); err != nil {
		return application.PipelineRevisionSnapshot{}, fmt.Errorf("revision: %w", application.ErrInvalidInput)
	}
	opCtx, cancel := s.withOpTimeout(ctx)
	defer cancel()

	row := s.pool.QueryRow(opCtx, `
		SELECT
			pipeline_id, revision, digest,
			processor_id, processor_version,
			input_schema_id, input_schema_digest, input_schema_bytes,
			output_schema_id, output_schema_digest, output_schema_bytes,
			additional_schemas,
			event_type, event_schema_version, event_source,
			topic, key_field,
			max_processing_attempts, processing_deadline_seconds,
			max_publication_attempts, publication_deadline_seconds,
			max_result_bytes, max_event_value_bytes
		FROM eventworks.pipeline_revisions
		WHERE pipeline_id = $1 AND revision = $2`,
		pipeline.String(), revision.String(),
	)
	snap, err := scanPipelineRevision(row)
	if err != nil {
		return application.PipelineRevisionSnapshot{}, mapPgError(err)
	}
	return snap, nil
}

// GetActivePipeline returns the currently active snapshot and enabled flag for pipeline.
func (s *Store) GetActivePipeline(ctx context.Context, pipeline domain.PipelineID) (application.PipelineRevisionSnapshot, bool, error) {
	if err := pipeline.Validate(); err != nil {
		return application.PipelineRevisionSnapshot{}, false, fmt.Errorf("pipeline id: %w", application.ErrInvalidInput)
	}
	opCtx, cancel := s.withOpTimeout(ctx)
	defer cancel()

	var (
		enabled        bool
		pipeStr        string
		revStr         string
		digest         string
		procIDStr      string
		procVerStr     string
		inID           string
		inDigest       string
		inBytes        []byte
		outID          string
		outDigest      string
		outBytes       []byte
		addJSON        []byte
		eventType      string
		eventSchemaVer string
		eventSource    string
		topic          string
		keyField       string
		maxProcAtt     int
		procDlSec      int
		maxPubAtt      int
		pubDlSec       int
		maxResBytes    int64
		maxEvtBytes    int64
	)

	err := s.pool.QueryRow(opCtx, `
		SELECT
			a.enabled,
			r.pipeline_id, r.revision, r.digest,
			r.processor_id, r.processor_version,
			r.input_schema_id, r.input_schema_digest, r.input_schema_bytes,
			r.output_schema_id, r.output_schema_digest, r.output_schema_bytes,
			r.additional_schemas,
			r.event_type, r.event_schema_version, r.event_source,
			r.topic, r.key_field,
			r.max_processing_attempts, r.processing_deadline_seconds,
			r.max_publication_attempts, r.publication_deadline_seconds,
			r.max_result_bytes, r.max_event_value_bytes
		FROM eventworks.pipeline_activations a
		JOIN eventworks.pipeline_revisions r
		  ON r.pipeline_id = a.pipeline_id AND r.revision = a.active_revision
		WHERE a.pipeline_id = $1`,
		pipeline.String(),
	).Scan(
		&enabled,
		&pipeStr, &revStr, &digest,
		&procIDStr, &procVerStr,
		&inID, &inDigest, &inBytes,
		&outID, &outDigest, &outBytes,
		&addJSON,
		&eventType, &eventSchemaVer, &eventSource,
		&topic, &keyField,
		&maxProcAtt, &procDlSec,
		&maxPubAtt, &pubDlSec,
		&maxResBytes, &maxEvtBytes,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return application.PipelineRevisionSnapshot{}, false, application.ErrNotFound
		}
		return application.PipelineRevisionSnapshot{}, false, mapPgError(err)
	}

	snap, err := buildValidatedSnapshot(
		pipeStr, revStr, digest, procIDStr, procVerStr,
		inID, inDigest, inBytes, outID, outDigest, outBytes, addJSON,
		eventType, eventSchemaVer, eventSource, topic, keyField,
		maxProcAtt, procDlSec, maxPubAtt, pubDlSec, maxResBytes, maxEvtBytes,
	)
	if err != nil {
		return application.PipelineRevisionSnapshot{}, false, err
	}
	return snap, enabled, nil
}

func scanPipelineRevision(row pgx.Row) (application.PipelineRevisionSnapshot, error) {
	var (
		pipeStr        string
		revStr         string
		digest         string
		procIDStr      string
		procVerStr     string
		inID           string
		inDigest       string
		inBytes        []byte
		outID          string
		outDigest      string
		outBytes       []byte
		addJSON        []byte
		eventType      string
		eventSchemaVer string
		eventSource    string
		topic          string
		keyField       string
		maxProcAtt     int
		procDlSec      int
		maxPubAtt      int
		pubDlSec       int
		maxResBytes    int64
		maxEvtBytes    int64
	)
	if err := row.Scan(
		&pipeStr, &revStr, &digest,
		&procIDStr, &procVerStr,
		&inID, &inDigest, &inBytes,
		&outID, &outDigest, &outBytes,
		&addJSON,
		&eventType, &eventSchemaVer, &eventSource,
		&topic, &keyField,
		&maxProcAtt, &procDlSec,
		&maxPubAtt, &pubDlSec,
		&maxResBytes, &maxEvtBytes,
	); err != nil {
		return application.PipelineRevisionSnapshot{}, err
	}
	return buildValidatedSnapshot(
		pipeStr, revStr, digest, procIDStr, procVerStr,
		inID, inDigest, inBytes, outID, outDigest, outBytes, addJSON,
		eventType, eventSchemaVer, eventSource, topic, keyField,
		maxProcAtt, procDlSec, maxPubAtt, pubDlSec, maxResBytes, maxEvtBytes,
	)
}

func buildValidatedSnapshot(
	pipeStr, revStr, digest, procIDStr, procVerStr string,
	inID, inDigest string, inBytes []byte,
	outID, outDigest string, outBytes []byte, addJSON []byte,
	eventType, eventSchemaVer, eventSource, topic, keyField string,
	maxProcAtt, procDlSec, maxPubAtt, pubDlSec int,
	maxResBytes, maxEvtBytes int64,
) (application.PipelineRevisionSnapshot, error) {
	pipeID, err := domain.ParsePipelineID(pipeStr)
	if err != nil {
		return application.PipelineRevisionSnapshot{}, fmt.Errorf("stored pipeline_id invalid: %w", application.ErrInvalidConfig)
	}
	rev, err := domain.ParsePipelineRevision(revStr)
	if err != nil {
		return application.PipelineRevisionSnapshot{}, fmt.Errorf("stored revision invalid: %w", application.ErrInvalidConfig)
	}
	procID, err := domain.ParseProcessorID(procIDStr)
	if err != nil {
		return application.PipelineRevisionSnapshot{}, fmt.Errorf("stored processor_id invalid: %w", application.ErrInvalidConfig)
	}
	procVer, err := domain.ParseProcessorVersion(procVerStr)
	if err != nil {
		return application.PipelineRevisionSnapshot{}, fmt.Errorf("stored processor_version invalid: %w", application.ErrInvalidConfig)
	}
	procKey, err := domain.NewProcessorKey(procID, procVer)
	if err != nil {
		return application.PipelineRevisionSnapshot{}, fmt.Errorf("stored processor_key invalid: %w", application.ErrInvalidConfig)
	}

	var addMapStr map[string]string
	if len(addJSON) > 0 {
		if err := json.Unmarshal(addJSON, &addMapStr); err != nil {
			return application.PipelineRevisionSnapshot{}, fmt.Errorf("stored additional_schemas invalid: %w", application.ErrInvalidConfig)
		}
	}
	var addSchemas map[string][]byte
	if len(addMapStr) > 0 {
		addSchemas = make(map[string][]byte, len(addMapStr))
		for k, v := range addMapStr {
			addSchemas[k] = []byte(v)
		}
	}

	snap := application.PipelineRevisionSnapshot{
		Pipeline:               pipeID,
		Revision:               rev,
		Digest:                 digest,
		Processor:              procKey,
		InputSchemaID:          inID,
		InputSchemaDigest:      inDigest,
		InputSchemaBytes:       inBytes,
		OutputSchemaID:         outID,
		OutputSchemaDigest:     outDigest,
		OutputSchemaBytes:      outBytes,
		AdditionalSchemas:      addSchemas,
		EventType:              eventType,
		EventSchemaVersion:     eventSchemaVer,
		EventSource:            eventSource,
		Topic:                  topic,
		KeyField:               keyField,
		MaxProcessingAttempts:  maxProcAtt,
		ProcessingDeadline:     time.Duration(procDlSec) * time.Second,
		MaxPublicationAttempts: maxPubAtt,
		PublicationDeadline:    time.Duration(pubDlSec) * time.Second,
		MaxResultBytes:         maxResBytes,
		MaxEventValueBytes:     maxEvtBytes,
	}
	if err := snap.Validate(); err != nil {
		return application.PipelineRevisionSnapshot{}, err
	}
	return snap, nil
}
