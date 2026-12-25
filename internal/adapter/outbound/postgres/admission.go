package postgres

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/domain"
)

var (
	_ application.DurableAdmissionStore = (*Store)(nil)
	_ application.JobRecordStore        = (*Store)(nil)
)

// LookupIdempotency resolves an existing scoped idempotency record along with
// the server-recorded job ownership and status snapshot.
func (s *Store) LookupIdempotency(ctx context.Context, scope application.IdempotencyScope) (application.IdempotencyRecord, bool, error) {
	if err := scope.Validate(); err != nil {
		return application.IdempotencyRecord{}, false, err
	}
	opCtx, cancel := s.withOpTimeout(ctx)
	defer cancel()

	rec, found, err := lookupIdempotencyQuery(opCtx, s.pool, scope)
	if err != nil {
		return application.IdempotencyRecord{}, false, mapPgError(err)
	}
	return rec, found, nil
}

type queryRower interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func lookupIdempotencyQuery(ctx context.Context, q queryRower, scope application.IdempotencyScope) (application.IdempotencyRecord, bool, error) {
	var (
		jobIDStr    string
		issuer      string
		subject     string
		pipeStr     string
		revStr      string
		statusStr   string
		corrStr     string
		createdAt   time.Time
		updatedAt   time.Time
		procAtt     int
		pubAtt      int
		failureCode *string
		bodySHA     []byte
	)
	err := q.QueryRow(ctx, `
		SELECT
			j.id,
			j.principal_issuer,
			j.principal_subject,
			j.pipeline_id,
			j.pipeline_revision,
			j.status,
			j.correlation_id,
			j.created_at,
			j.updated_at,
			j.process_attempt_total,
			COALESCE(p.attempt_total, 0),
			j.failure_code,
			ik.body_sha256
		FROM eventworks.idempotency_keys ik
		JOIN eventworks.jobs j ON j.id = ik.job_id
		LEFT JOIN eventworks.publications p ON p.job_id = j.id
		WHERE ik.principal_issuer = $1
		  AND ik.principal_subject = $2
		  AND ik.pipeline_id = $3
		  AND ik.idempotency_key = $4`,
		scope.Principal().Issuer(),
		scope.Principal().Subject(),
		scope.Pipeline().String(),
		scope.Key().Value(),
	).Scan(
		&jobIDStr, &issuer, &subject, &pipeStr, &revStr, &statusStr, &corrStr,
		&createdAt, &updatedAt, &procAtt, &pubAtt, &failureCode, &bodySHA,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return application.IdempotencyRecord{}, false, nil
		}
		return application.IdempotencyRecord{}, false, err
	}

	snap, owner, err := buildJobSnapshotAndOwner(
		jobIDStr, issuer, subject, pipeStr, revStr, statusStr, corrStr,
		createdAt, updatedAt, procAtt, pubAtt, failureCode,
	)
	if err != nil {
		return application.IdempotencyRecord{}, false, err
	}
	fp := application.RequestFingerprint(hex.EncodeToString(bodySHA))
	if err := fp.Validate(); err != nil {
		return application.IdempotencyRecord{}, false, err
	}
	return application.IdempotencyRecord{
		Job:         snap,
		Owner:       owner.Owner,
		Pipeline:    owner.Pipeline,
		Fingerprint: fp,
	}, true, nil
}

// CommitAdmission performs atomic T1 durable job admission under global lock
// ordering (capacity -> pipeline_activations -> jobs -> idempotency_keys/job_history).
// If a concurrent request with the same IdempotencyScope wins first, CommitAdmission
// returns Created=false with the winning IdempotencyRecord without mutating capacity.
func (s *Store) CommitAdmission(ctx context.Context, req application.AdmitJobRequest) (application.AdmitJobResult, error) {
	if err := validateAdmitJobRequest(req); err != nil {
		return application.AdmitJobResult{}, err
	}
	bodySHA, err := hex.DecodeString(req.Fingerprint.String())
	if err != nil || len(bodySHA) != 32 {
		return application.AdmitJobResult{}, fmt.Errorf("invalid fingerprint hex: %w", application.ErrInvalidInput)
	}
	metaJSON := []byte("{}")
	if len(req.Metadata) > 0 {
		metaJSON, err = json.Marshal(req.Metadata)
		if err != nil {
			return application.AdmitJobResult{}, fmt.Errorf("marshal metadata: %w", application.ErrInvalidEnvelope)
		}
	}

	var result application.AdmitJobResult
	var raceWinner bool

	err = s.runInTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		// Section 11: Reset attempt-local results on every retry attempt.
		result = application.AdmitJobResult{}
		raceWinner = false

		// Global Lock #1: serialize capacity guard and read shared durable integrity gate (F09).
		var activeJobs, actualBytes, reservedBytes int64
		var integrityBlocked bool
		if err := tx.QueryRow(ctx, `
			SELECT active_jobs, actual_logical_bytes, reserved_logical_bytes, integrity_blocked
			FROM eventworks.capacity
			WHERE id = 1
			FOR UPDATE`,
		).Scan(&activeJobs, &actualBytes, &reservedBytes, &integrityBlocked); err != nil {
			return err
		}

		// Recheck scoped idempotency inside the serialized transaction so existing
		// authorized replays (200) and conflicts (409) remain resolvable while new admission is blocked (F09).
		existing, found, err := lookupIdempotencyQuery(ctx, tx, req.Scope)
		if err != nil {
			return err
		}
		if found {
			result = application.AdmitJobResult{Created: false, Record: existing}
			return nil
		}

		// F09: Shared database-owned fail-closed admission gate across all instances and restarts.
		if integrityBlocked {
			return application.ErrCapacityDrift
		}

		// Global Lock #2 (Decision R / F09): verify this runtime instance's approved
		// configuration-set generation & digest before admitting new durable work.
		// Preserves global lock order: capacity -> config_activation_state -> pipeline_activations.
		// Historical authorized replays (200) and conflicts (409) were already resolved above.
		if req.ExpectedConfigGeneration > 0 {
			var activeGen int64
			var activeDigest string
			if err := tx.QueryRow(ctx, `
				SELECT generation, config_digest
				FROM eventworks.config_activation_state
				WHERE id = 1
				FOR SHARE`,
			).Scan(&activeGen, &activeDigest); err != nil {
				return err
			}
			if activeGen != req.ExpectedConfigGeneration || activeDigest != req.ExpectedConfigDigest {
				return fmt.Errorf("runtime configuration generation %d is stale (active generation %d): %w",
					req.ExpectedConfigGeneration, activeGen, application.ErrDependencyUnavailable)
			}
		}

		// Global Lock #3: verify pipeline remains enabled at the validated revision & digest.
		var activeRev string
		var enabled bool
		var revDigest string
		err = tx.QueryRow(ctx, `
			SELECT a.active_revision, a.enabled, r.digest
			FROM eventworks.pipeline_activations a
			JOIN eventworks.pipeline_revisions r
			  ON r.pipeline_id = a.pipeline_id AND r.revision = a.active_revision
			WHERE a.pipeline_id = $1
			FOR SHARE OF a`,
			req.Pipeline.String(),
		).Scan(&activeRev, &enabled, &revDigest)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return application.ErrNotFound
			}
			return err
		}
		if !enabled {
			return application.ErrPipelineDisabled
		}
		if activeRev != req.Revision.String() || revDigest != req.RevisionDigest {
			return fmt.Errorf("active pipeline revision changed during admission: %w", application.ErrInvalidState)
		}

		// Checked logical capacity and reservation accounting.
		inputLen := int64(len(req.Payload))
		newActive, err := checkedAddInt64(activeJobs, 1)
		if err != nil {
			return err
		}
		if newActive > req.MaxActiveJobs {
			return application.ErrCapacityExceeded
		}
		newActual, err := checkedAddInt64(actualBytes, inputLen)
		if err != nil {
			return err
		}
		newReserved, err := checkedAddInt64(reservedBytes, req.ReservedBytes)
		if err != nil {
			return err
		}
		totalLogical, err := checkedAddInt64(newActual, newReserved)
		if err != nil {
			return err
		}
		if totalLogical > req.MaxLogicalBytes {
			return application.ErrCapacityExceeded
		}

		var tpVal *string
		if !req.TraceParent.IsZero() {
			s := req.TraceParent.String()
			tpVal = &s
		}

		deadlineSecs := req.ProcessingDeadline.Seconds()
		var createdAt, updatedAt time.Time
		if err := tx.QueryRow(ctx, `
			INSERT INTO eventworks.jobs (
				id, principal_issuer, principal_subject,
				pipeline_id, pipeline_revision,
				input_bytes, metadata, correlation_id, traceparent,
				status,
				process_attempt_total, process_generation, process_generation_attempt,
				max_attempts,
				processing_deadline, next_at,
				lease_owner, lease_fence, lease_until,
				input_bytes_len, reserved_bytes, committed_bytes
			) VALUES (
				$1, $2, $3,
				$4, $5,
				$6, $7, $8, $9,
				'ACCEPTED',
				0, 1, 0,
				$10,
				clock_timestamp() + make_interval(secs => $11),
				clock_timestamp(),
				NULL, 0, NULL,
				$12, $13, 0
			)
			RETURNING created_at, updated_at`,
			req.JobID.String(),
			req.Principal.Issuer(),
			req.Principal.Subject(),
			req.Pipeline.String(),
			req.Revision.String(),
			[]byte(req.Payload),
			metaJSON,
			req.CorrelationID.String(),
			tpVal,
			req.MaxAttempts,
			deadlineSecs,
			inputLen,
			req.ReservedBytes,
		).Scan(&createdAt, &updatedAt); err != nil {
			return err
		}

		if _, err := tx.Exec(ctx, `
			INSERT INTO eventworks.idempotency_keys (
				principal_issuer, principal_subject, pipeline_id, idempotency_key,
				body_sha256, job_id
			) VALUES ($1, $2, $3, $4, $5, $6)`,
			req.Scope.Principal().Issuer(),
			req.Scope.Principal().Subject(),
			req.Scope.Pipeline().String(),
			req.Scope.Key().Value(),
			bodySHA,
			req.JobID.String(),
		); err != nil {
			if isUniqueViolation(err) {
				raceWinner = true
			}
			return err
		}

		if _, err := tx.Exec(ctx, `
			INSERT INTO eventworks.job_history (
				job_id, transition, actor_issuer, actor_subject, reason, attempt, fence
			) VALUES ($1, 'ACCEPTED', $2, $3, 'durable_admission', 0, 0)`,
			req.JobID.String(),
			req.Principal.Issuer(),
			req.Principal.Subject(),
		); err != nil {
			return err
		}

		if _, err := tx.Exec(ctx, `
			UPDATE eventworks.capacity
			   SET active_jobs = $1,
			       actual_logical_bytes = $2,
			       reserved_logical_bytes = $3,
			       updated_at = clock_timestamp()
			 WHERE id = 1`,
			newActive, newActual, newReserved,
		); err != nil {
			return err
		}

		if s.hooks != nil && s.hooks.AfterT1BeforeCommit != nil {
			if err := s.hooks.AfterT1BeforeCommit(ctx); err != nil {
				return err
			}
		}

		statusURL, err := application.CanonicalJobStatusURL(req.JobID)
		if err != nil {
			return err
		}
		result = application.AdmitJobResult{
			Created: true,
			Record: application.IdempotencyRecord{
				Job: application.JobSnapshot{
					JobID:               req.JobID,
					Status:              domain.JobStateAccepted,
					StatusURL:           statusURL,
					Pipeline:            req.Pipeline,
					Revision:            req.Revision,
					CorrelationID:       req.CorrelationID,
					CreatedAt:           createdAt.UTC(),
					UpdatedAt:           updatedAt.UTC(),
					ProcessingAttempts:  0,
					PublicationAttempts: 0,
				},
				Owner:       req.Principal,
				Pipeline:    req.Pipeline,
				Fingerprint: req.Fingerprint,
			},
		}
		return nil
	})
	if err != nil {
		if raceWinner {
			rec, found, lookupErr := s.LookupIdempotency(ctx, req.Scope)
			if lookupErr == nil && found {
				return application.AdmitJobResult{Created: false, Record: rec}, nil
			}
		}
		return application.AdmitJobResult{}, err
	}

	if s.hooks != nil && s.hooks.AfterT1CommitAmbiguous != nil {
		if hookErr := s.hooks.AfterT1CommitAmbiguous(ctx); hookErr != nil {
			return application.AdmitJobResult{}, fmt.Errorf("simulated commit ambiguity: %w", application.ErrAmbiguousCommit)
		}
	}

	return result, nil
}

// ReconcileAdmission checks durable state after an uncertain T1 commit outcome
// without fabricating 202 when persistence cannot be confirmed.
func (s *Store) ReconcileAdmission(
	ctx context.Context,
	scope application.IdempotencyScope,
	fingerprint application.RequestFingerprint,
	jobID domain.JobID,
) (application.AdmitJobResult, bool, error) {
	rec, found, err := s.LookupIdempotency(ctx, scope)
	if err != nil {
		return application.AdmitJobResult{}, false, err
	}
	if !found {
		return application.AdmitJobResult{}, false, nil
	}
	created := rec.Job.JobID == jobID && rec.Fingerprint == fingerprint
	return application.AdmitJobResult{Created: created, Record: rec}, true, nil
}

// GetJobWithOwner retrieves a single durable job snapshot along with its
// server-recorded owner and pipeline identity (never exposing raw payload).
func (s *Store) GetJobWithOwner(ctx context.Context, jobID domain.JobID) (application.JobSnapshot, application.ResourceOwnership, error) {
	if err := jobID.Validate(); err != nil {
		return application.JobSnapshot{}, application.ResourceOwnership{}, fmt.Errorf("job id: %w", application.ErrInvalidInput)
	}
	opCtx, cancel := s.withOpTimeout(ctx)
	defer cancel()

	var (
		jobIDStr    string
		issuer      string
		subject     string
		pipeStr     string
		revStr      string
		statusStr   string
		corrStr     string
		createdAt   time.Time
		updatedAt   time.Time
		procAtt     int
		pubAtt      int
		procGen     int
		pubGen      int
		failureCode *string
	)
	err := s.pool.QueryRow(opCtx, `
		SELECT
			j.id,
			j.principal_issuer,
			j.principal_subject,
			j.pipeline_id,
			j.pipeline_revision,
			j.status,
			j.correlation_id,
			j.created_at,
			j.updated_at,
			j.process_attempt_total,
			COALESCE(p.attempt_total, 0),
			j.process_generation,
			COALESCE(p.generation, 0),
			j.failure_code
		FROM eventworks.jobs j
		LEFT JOIN eventworks.publications p ON p.job_id = j.id
		WHERE j.id = $1`,
		jobID.String(),
	).Scan(
		&jobIDStr, &issuer, &subject, &pipeStr, &revStr, &statusStr, &corrStr,
		&createdAt, &updatedAt, &procAtt, &pubAtt, &procGen, &pubGen, &failureCode,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return application.JobSnapshot{}, application.ResourceOwnership{}, application.ErrNotFound
		}
		return application.JobSnapshot{}, application.ResourceOwnership{}, mapPgError(err)
	}
	snap, owner, err := buildJobSnapshotAndOwner(
		jobIDStr, issuer, subject, pipeStr, revStr, statusStr, corrStr,
		createdAt, updatedAt, procAtt, pubAtt, failureCode,
	)
	if err != nil {
		return application.JobSnapshot{}, application.ResourceOwnership{}, err
	}
	snap.ProcessingGeneration = procGen
	snap.PublicationGeneration = pubGen
	return snap, owner, nil
}

func validateAdmitJobRequest(req application.AdmitJobRequest) error {
	if err := req.JobID.Validate(); err != nil {
		return fmt.Errorf("job id: %w", application.ErrInvalidInput)
	}
	if _, err := application.CanonicalJobStatusURL(req.JobID); err != nil {
		return err
	}
	if err := req.Principal.Validate(); err != nil {
		return err
	}
	if err := req.Pipeline.Validate(); err != nil {
		return fmt.Errorf("pipeline: %w", application.ErrInvalidEnvelope)
	}
	if err := req.Revision.Validate(); err != nil {
		return fmt.Errorf("revision: %w", application.ErrInvalidConfig)
	}
	if len(req.RevisionDigest) != 64 {
		return fmt.Errorf("revision digest: %w", application.ErrInvalidConfig)
	}
	if err := req.Scope.Validate(); err != nil {
		return err
	}
	if err := req.Fingerprint.Validate(); err != nil {
		return err
	}
	if len(req.Payload) < 2 {
		return fmt.Errorf("payload: %w", application.ErrInvalidEnvelope)
	}
	if err := req.CorrelationID.Validate(); err != nil {
		return err
	}
	if req.MaxAttempts < 1 || req.ProcessingDeadline < time.Second || req.ReservedBytes < 0 || req.MaxActiveJobs < 1 || req.MaxLogicalBytes < 1 {
		return fmt.Errorf("admission policy bounds invalid: %w", application.ErrInvalidConfig)
	}
	if req.ExpectedConfigGeneration < 0 || req.ExpectedConfigGeneration > application.MaxConfigGeneration {
		return fmt.Errorf("expected config generation out of bounds: %w", application.ErrInvalidConfig)
	}
	if req.ExpectedConfigGeneration > 0 && len(req.ExpectedConfigDigest) != 64 {
		return fmt.Errorf("expected config digest required when expected config generation is set: %w", application.ErrInvalidConfig)
	}
	return nil
}

func buildJobSnapshotAndOwner(
	jobIDStr, issuer, subject, pipeStr, revStr, statusStr, corrStr string,
	createdAt, updatedAt time.Time,
	procAtt, pubAtt int,
	failureCode *string,
) (application.JobSnapshot, application.ResourceOwnership, error) {
	jobID, err := domain.ParseJobID(jobIDStr)
	if err != nil {
		return application.JobSnapshot{}, application.ResourceOwnership{}, fmt.Errorf("stored job id: %w", application.ErrInvalidState)
	}
	statusURL, err := application.CanonicalJobStatusURL(jobID)
	if err != nil {
		return application.JobSnapshot{}, application.ResourceOwnership{}, err
	}
	ownerKey, err := application.NewPrincipalKey(issuer, subject)
	if err != nil {
		return application.JobSnapshot{}, application.ResourceOwnership{}, err
	}
	pipeID, err := domain.ParsePipelineID(pipeStr)
	if err != nil {
		return application.JobSnapshot{}, application.ResourceOwnership{}, fmt.Errorf("stored pipeline id: %w", application.ErrInvalidState)
	}
	rev, err := domain.ParsePipelineRevision(revStr)
	if err != nil {
		return application.JobSnapshot{}, application.ResourceOwnership{}, fmt.Errorf("stored revision: %w", application.ErrInvalidState)
	}
	state, err := domain.ParseJobState(statusStr)
	if err != nil {
		return application.JobSnapshot{}, application.ResourceOwnership{}, fmt.Errorf("stored status: %w", application.ErrInvalidState)
	}
	corrID, err := application.ParseCorrelationID(corrStr)
	if err != nil {
		return application.JobSnapshot{}, application.ResourceOwnership{}, err
	}
	var failCopy *string
	if failureCode != nil {
		fc := *failureCode
		failCopy = &fc
	}
	snap := application.JobSnapshot{
		JobID:               jobID,
		Status:              state,
		StatusURL:           statusURL,
		Pipeline:            pipeID,
		Revision:            rev,
		CorrelationID:       corrID,
		CreatedAt:           createdAt.UTC(),
		UpdatedAt:           updatedAt.UTC(),
		ProcessingAttempts:  procAtt,
		PublicationAttempts: pubAtt,
		FailureCode:         failCopy,
	}
	ownership := application.ResourceOwnership{
		Owner:    ownerKey,
		Pipeline: pipeID,
	}
	return snap, ownership, nil
}
