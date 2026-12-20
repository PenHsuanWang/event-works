package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/PenHsuanWang/event-works/internal/application"
	"github.com/PenHsuanWang/event-works/internal/domain"
)

var (
	_ application.JobExecutionStore = (*Store)(nil)
	_ application.ScopedJobClaimer  = (*Store)(nil)
	_ application.CapacityStore     = (*Store)(nil)
)

// ClaimJobs is the explicit unscoped direct-store/test seam for T2 job claiming.
// Production business runtimes must use ClaimJobsScoped with exact compiled
// processor keys (Decision R / F09).
func (s *Store) ClaimJobs(ctx context.Context, leaseOwner string, limit int, leaseDuration time.Duration) ([]application.JobClaim, error) {
	return s.ClaimJobsScoped(ctx, leaseOwner, limit, leaseDuration, application.JobClaimEligibility{
		AllowUnscopedForTest: true,
	})
}

// ClaimJobsScoped atomically leases up to limit eligible jobs using FOR UPDATE SKIP LOCKED,
// DB-authoritative clock_timestamp() lease expiry, and monotonically increasing fences.
// When !eligibility.AllowUnscopedForTest, filters strictly by exact compiled
// (processor_id, processor_version) pairs BEFORE applying LIMIT and BEFORE mutating
// attempt counters or leases, and rechecks eligibility inside the transaction (Decision R / F09).
func (s *Store) ClaimJobsScoped(
	ctx context.Context,
	leaseOwner string,
	limit int,
	leaseDuration time.Duration,
	eligibility application.JobClaimEligibility,
) ([]application.JobClaim, error) {
	if len(leaseOwner) == 0 || len(leaseOwner) > 128 || strings.TrimSpace(leaseOwner) != leaseOwner {
		return nil, fmt.Errorf("invalid lease owner: %w", application.ErrInvalidConfig)
	}
	if limit < 1 || leaseDuration < 100*time.Millisecond {
		return nil, fmt.Errorf("invalid claim limit or lease duration: %w", application.ErrInvalidConfig)
	}
	if err := eligibility.Validate(); err != nil {
		return nil, err
	}

	var (
		scoped     = !eligibility.AllowUnscopedForTest
		procIDs    []string
		procVers   []string
		allowedSet map[domain.ProcessorKey]struct{}
	)
	if scoped {
		procIDs = make([]string, 0, len(eligibility.Processors))
		procVers = make([]string, 0, len(eligibility.Processors))
		allowedSet = make(map[domain.ProcessorKey]struct{}, len(eligibility.Processors))
		for _, k := range eligibility.Processors {
			if _, dup := allowedSet[k]; dup {
				continue
			}
			allowedSet[k] = struct{}{}
			procIDs = append(procIDs, k.ID().String())
			procVers = append(procVers, k.Version().String())
		}
	}

	var claims []application.JobClaim
	err := s.runInTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		var (
			rows pgx.Rows
			err  error
		)
		if scoped {
			rows, err = tx.Query(ctx, `
				SELECT
					j.id, j.principal_issuer, j.principal_subject,
					j.pipeline_id, j.pipeline_revision,
					j.input_bytes, j.metadata, j.correlation_id, j.traceparent,
					j.status,
					j.process_attempt_total, j.process_generation, j.process_generation_attempt,
					j.max_attempts, j.processing_deadline, j.lease_until,
					pr.processor_id, pr.processor_version
				FROM eventworks.jobs j
				JOIN eventworks.pipeline_revisions pr
				  ON pr.pipeline_id = j.pipeline_id AND pr.revision = j.pipeline_revision
				WHERE (pr.processor_id, pr.processor_version) IN (
					SELECT * FROM unnest($2::text[], $3::text[])
				)
				  AND (
					(
						j.status IN ('ACCEPTED', 'PROCESS_RETRYING')
						AND j.next_at <= clock_timestamp()
						AND j.processing_deadline > clock_timestamp()
						AND j.process_generation_attempt < j.max_attempts
					) OR (
						j.status = 'PROCESSING'
						AND j.lease_until <= clock_timestamp()
						AND j.processing_deadline > clock_timestamp()
						AND j.process_generation_attempt < j.max_attempts
					)
				)
				ORDER BY j.next_at ASC, j.created_at ASC, j.id ASC
				LIMIT $1
				FOR UPDATE OF j SKIP LOCKED`,
				limit, procIDs, procVers,
			)
		} else {
			rows, err = tx.Query(ctx, `
				SELECT
					j.id, j.principal_issuer, j.principal_subject,
					j.pipeline_id, j.pipeline_revision,
					j.input_bytes, j.metadata, j.correlation_id, j.traceparent,
					j.status,
					j.process_attempt_total, j.process_generation, j.process_generation_attempt,
					j.max_attempts, j.processing_deadline, j.lease_until,
					pr.processor_id, pr.processor_version
				FROM eventworks.jobs j
				JOIN eventworks.pipeline_revisions pr
				  ON pr.pipeline_id = j.pipeline_id AND pr.revision = j.pipeline_revision
				WHERE (
					j.status IN ('ACCEPTED', 'PROCESS_RETRYING')
					AND j.next_at <= clock_timestamp()
					AND j.processing_deadline > clock_timestamp()
					AND j.process_generation_attempt < j.max_attempts
				) OR (
					j.status = 'PROCESSING'
					AND j.lease_until <= clock_timestamp()
					AND j.processing_deadline > clock_timestamp()
					AND j.process_generation_attempt < j.max_attempts
				)
				ORDER BY j.next_at ASC, j.created_at ASC, j.id ASC
				LIMIT $1
				FOR UPDATE OF j SKIP LOCKED`,
				limit,
			)
		}
		if err != nil {
			return err
		}

		type lockedRow struct {
			id           string
			issuer       string
			subject      string
			pipeID       string
			rev          string
			inputBytes   []byte
			metaJSON     []byte
			corrID       string
			traceParent  *string
			prevStatus   string
			gen          int
			maxAtt       int
			deadline     time.Time
			prevLeaseEnd *time.Time
			procID       string
			procVer      string
		}
		var candidates []lockedRow
		for rows.Next() {
			var r lockedRow
			if err := rows.Scan(
				&r.id, &r.issuer, &r.subject,
				&r.pipeID, &r.rev,
				&r.inputBytes, &r.metaJSON, &r.corrID, &r.traceParent,
				&r.prevStatus,
				new(int), &r.gen, new(int),
				&r.maxAtt, &r.deadline, &r.prevLeaseEnd,
				&r.procID, &r.procVer,
			); err != nil {
				rows.Close()
				return err
			}
			candidates = append(candidates, r)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()

		leaseSecs := leaseDuration.Seconds()
		claims = claims[:0]

		for _, cand := range candidates {
			if scoped {
				pID, err1 := domain.ParseProcessorID(cand.procID)
				pVer, err2 := domain.ParseProcessorVersion(cand.procVer)
				pKey, err3 := domain.NewProcessorKey(pID, pVer)
				if err1 != nil || err2 != nil || err3 != nil {
					continue
				}
				if _, ok := allowedSet[pKey]; !ok {
					continue
				}
			}
			// Re-verify fresh DB-time eligibility after row lock acquisition.
			var (
				newFence int64
				newUntil time.Time
				attTotal int
				genAtt   int
				dbNow    time.Time
			)
			err := tx.QueryRow(ctx, `
				UPDATE eventworks.jobs
				   SET status = 'PROCESSING',
				       lease_owner = $2,
				       lease_fence = lease_fence + 1,
				       lease_until = LEAST(clock_timestamp() + make_interval(secs => $3), processing_deadline),
				       process_attempt_total = process_attempt_total + 1,
				       process_generation_attempt = process_generation_attempt + 1,
				       updated_at = clock_timestamp()
				 WHERE id = $1
				   AND processing_deadline > clock_timestamp()
				   AND process_generation_attempt < max_attempts
				   AND (
				       (status IN ('ACCEPTED', 'PROCESS_RETRYING') AND next_at <= clock_timestamp())
				       OR (status = 'PROCESSING' AND lease_until <= clock_timestamp())
				   )
				 RETURNING lease_fence, lease_until, process_attempt_total, process_generation_attempt, clock_timestamp()`,
				cand.id, leaseOwner, leaseSecs,
			).Scan(&newFence, &newUntil, &attTotal, &genAtt, &dbNow)
			if err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					continue
				}
				return err
			}

			recovered := cand.prevStatus == string(domain.JobStateProcessing)
			transition := "PROCESSING"
			reason := "claimed"
			if recovered {
				transition = "RECOVERED"
				reason = "expired_lease_reclaimed"
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO eventworks.job_history (job_id, transition, reason, attempt, fence)
				VALUES ($1, $2, $3, $4, $5)`,
				cand.id, transition, reason, attTotal, newFence,
			); err != nil {
				return err
			}

			jobID, err := domain.ParseJobID(cand.id)
			if err != nil {
				return err
			}
			ownerKey, err := application.NewPrincipalKey(cand.issuer, cand.subject)
			if err != nil {
				return err
			}
			pipeID, err := domain.ParsePipelineID(cand.pipeID)
			if err != nil {
				return err
			}
			rev, err := domain.ParsePipelineRevision(cand.rev)
			if err != nil {
				return err
			}
			corrID, err := application.ParseCorrelationID(cand.corrID)
			if err != nil {
				return err
			}
			var meta map[string]string
			if len(cand.metaJSON) > 0 {
				_ = json.Unmarshal(cand.metaJSON, &meta)
			}

			var tp application.TraceParent
			if cand.traceParent != nil && *cand.traceParent != "" {
				if parsed, tpErr := application.ParseTraceParent(*cand.traceParent); tpErr == nil {
					tp = parsed
				}
			}

			claims = append(claims, application.JobClaim{
				JobID:                     jobID,
				Owner:                     ownerKey,
				Pipeline:                  pipeID,
				Revision:                  rev,
				Payload:                   json.RawMessage(bytes.Clone(cand.inputBytes)),
				Metadata:                  meta,
				CorrelationID:             corrID,
				TraceParent:               tp,
				AttemptTotal:              attTotal,
				Generation:                cand.gen,
				GenerationAttempt:         genAtt,
				MaxAttempts:               cand.maxAtt,
				LeaseOwner:                leaseOwner,
				LeaseFence:                newFence,
				LeaseUntil:                newUntil.UTC(),
				ProcessingDeadline:        cand.deadline.UTC(),
				DBNow:                     dbNow.UTC(),
				RecoveredFromExpiredLease: recovered,
			})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return claims, nil
}

// RenewLease extends an active unexpired lease strictly matching (job_id, status='PROCESSING',
// lease_owner, lease_fence) using an explicit post-lock clock_timestamp() check
// (F07) and capping the extended lease by processing_deadline (F01).
// It NEVER revives an already-expired lease or crosses processing_deadline.
func (s *Store) RenewLease(ctx context.Context, jobID domain.JobID, leaseOwner string, fence int64, leaseDuration time.Duration) (time.Time, error) {
	if err := jobID.Validate(); err != nil {
		return time.Time{}, fmt.Errorf("job id: %w", application.ErrInvalidInput)
	}
	if len(leaseOwner) == 0 || fence <= 0 || leaseDuration < 100*time.Millisecond {
		return time.Time{}, application.ErrStaleLease
	}

	var newUntil time.Time
	err := s.runInTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		newUntil = time.Time{}
		var (
			status     string
			owner      *string
			curFence   int64
			leaseUntil *time.Time
			deadline   time.Time
			dbNow      time.Time
		)
		err := tx.QueryRow(ctx, `
			SELECT status, lease_owner, lease_fence, lease_until, processing_deadline
			FROM eventworks.jobs
			WHERE id = $1
			FOR UPDATE`,
			jobID.String(),
		).Scan(&status, &owner, &curFence, &leaseUntil, &deadline)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return application.ErrStaleLease
			}
			return err
		}
		if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&dbNow); err != nil {
			return err
		}
		if status != string(domain.JobStateProcessing) ||
			owner == nil || *owner != leaseOwner ||
			curFence != fence ||
			leaseUntil == nil || !leaseUntil.After(dbNow) ||
			!deadline.After(dbNow) {
			return application.ErrStaleLease
		}

		if err := tx.QueryRow(ctx, `
			UPDATE eventworks.jobs
			   SET lease_until = LEAST(clock_timestamp() + make_interval(secs => $2), processing_deadline),
			       updated_at  = clock_timestamp()
			 WHERE id = $1
			 RETURNING lease_until`,
			jobID.String(), leaseDuration.Seconds(),
		).Scan(&newUntil); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return time.Time{}, err
	}
	return newUntil.UTC(), nil
}

// CommitResultAndOutbox atomically persists the processing result, immutable
// PENDING publication outbox row, job transition to PUBLISH_PENDING, PROCESSED
// timeline milestone, and logical capacity reservation conversion in one short TX.
func (s *Store) CommitResultAndOutbox(ctx context.Context, commit application.ResultAndOutboxCommit) error {
	if err := validateResultCommit(commit); err != nil {
		return err
	}
	headersJSON := []byte("{}")
	if len(commit.EventHeaders) > 0 {
		var err error
		headersJSON, err = json.Marshal(commit.EventHeaders)
		if err != nil {
			return fmt.Errorf("marshal event headers: %w", application.ErrInvalidInput)
		}
	}

	err := s.runInTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		// Global Lock #1: capacity row FIRST.
		var capActive, capActual, capReserved int64
		if err := tx.QueryRow(ctx, `
			SELECT active_jobs, actual_logical_bytes, reserved_logical_bytes
			FROM eventworks.capacity
			WHERE id = 1
			FOR UPDATE`,
		).Scan(&capActive, &capActual, &capReserved); err != nil {
			return err
		}

		// Global Lock #3: lock target job row FIRST, then read post-lock clock_timestamp()
		// so a lease or processing_deadline that expires while blocked on FOR UPDATE is rejected (F01).
		var (
			status             string
			owner              *string
			fence              int64
			leaseUntil         *time.Time
			processingDeadline time.Time
			pipeID             string
			pipeRev            string
			attTotal           int
			jobReserved        int64
			dbNow              time.Time
		)
		err := tx.QueryRow(ctx, `
			SELECT status, lease_owner, lease_fence, lease_until,
			       processing_deadline, pipeline_id, pipeline_revision,
			       process_attempt_total, reserved_bytes
			FROM eventworks.jobs
			WHERE id = $1
			FOR UPDATE`,
			commit.JobID.String(),
		).Scan(&status, &owner, &fence, &leaseUntil, &processingDeadline, &pipeID, &pipeRev, &attTotal, &jobReserved)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return application.ErrNotFound
			}
			return err
		}
		if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&dbNow); err != nil {
			return err
		}

		// F01: Fenced DB-time ownership, unexpired-lease, AND unexpired processing_deadline check.
		if status != string(domain.JobStateProcessing) ||
			owner == nil || *owner != commit.LeaseOwner ||
			fence != commit.LeaseFence ||
			leaseUntil == nil || !leaseUntil.After(dbNow) ||
			!processingDeadline.After(dbNow) {
			return application.ErrStaleLease
		}

		// F02: Authoritatively verify commit metadata and byte bounds against the job's
		// stored immutable pipeline_revisions snapshot inside T4 (pure PK lookup, no external I/O).
		var (
			revProcID        string
			revProcVer       string
			revOutDigest     string
			revTopic         string
			revMaxPubAtt     int
			revPubDlSec      int
			revMaxResBytes   int64
			revMaxEventBytes int64
		)
		if err := tx.QueryRow(ctx, `
			SELECT processor_id, processor_version, output_schema_digest, topic,
			       max_publication_attempts, publication_deadline_seconds,
			       max_result_bytes, max_event_value_bytes
			FROM eventworks.pipeline_revisions
			WHERE pipeline_id = $1 AND revision = $2`,
			pipeID, pipeRev,
		).Scan(&revProcID, &revProcVer, &revOutDigest, &revTopic, &revMaxPubAtt, &revPubDlSec, &revMaxResBytes, &revMaxEventBytes); err != nil {
			return err
		}

		if commit.Processor.ID().String() != revProcID || commit.Processor.Version().String() != revProcVer {
			return fmt.Errorf("T4 processor %s does not match pinned revision %s@%s: %w",
				commit.Processor, revProcID, revProcVer, application.ErrInvalidState)
		}
		if commit.OutputSchemaDigest != revOutDigest {
			return fmt.Errorf("T4 output_schema_digest does not match pinned revision: %w", application.ErrInvalidState)
		}
		if commit.Topic != revTopic {
			return fmt.Errorf("T4 topic %q does not match pinned revision %q: %w",
				commit.Topic, revTopic, application.ErrInvalidState)
		}
		if commit.MaxPublicationAttempts != revMaxPubAtt || commit.PublicationDeadline != time.Duration(revPubDlSec)*time.Second {
			return fmt.Errorf("T4 publication policy does not match pinned revision: %w", application.ErrInvalidState)
		}
		resultLen := int64(len(commit.ResultBytes))
		eventLen := int64(len(commit.EventValueBytes))
		if resultLen > revMaxResBytes {
			return fmt.Errorf("T4 result bytes %d exceed pinned max_result_bytes %d: %w",
				resultLen, revMaxResBytes, application.ErrPayloadTooLarge)
		}
		if eventLen > revMaxEventBytes {
			return fmt.Errorf("T4 event value bytes %d exceed pinned max_event_value_bytes %d: %w",
				eventLen, revMaxEventBytes, application.ErrPayloadTooLarge)
		}
		addedBytes, err := checkedAddInt64(resultLen, eventLen)
		if err != nil {
			return err
		}
		if addedBytes > jobReserved {
			return fmt.Errorf("T4 actual output+event bytes %d exceed job reserved_bytes %d: %w",
				addedBytes, jobReserved, application.ErrCapacityExceeded)
		}

		if s.hooks != nil && s.hooks.BeforeT4ResultInsert != nil {
			if err := s.hooks.BeforeT4ResultInsert(ctx); err != nil {
				return err
			}
		}

		if _, err := tx.Exec(ctx, `
			INSERT INTO eventworks.results (
				job_id, data_bytes, output_schema_digest,
				processor_id, processor_version, processed_at
			) VALUES ($1, $2, $3, $4, $5, clock_timestamp())`,
			commit.JobID.String(),
			[]byte(commit.ResultBytes),
			commit.OutputSchemaDigest,
			commit.Processor.ID().String(),
			commit.Processor.Version().String(),
		); err != nil {
			return err
		}

		if s.hooks != nil && s.hooks.AfterT4ResultInsert != nil {
			if err := s.hooks.AfterT4ResultInsert(ctx); err != nil {
				return err
			}
		}

		if _, err := tx.Exec(ctx, `
			INSERT INTO eventworks.publications (
				event_id, job_id, topic, partition_key, value_bytes, headers,
				state, attempt_total, generation, generation_attempt,
				max_attempts, deadline, next_at, lease_owner, lease_fence, lease_until
			) VALUES (
				$1, $2, $3, $4, $5, $6,
				'PENDING', 0, 1, 0,
				$7,
				clock_timestamp() + make_interval(secs => $8),
				clock_timestamp(),
				NULL, 0, NULL
			)`,
			commit.EventID.String(),
			commit.JobID.String(),
			commit.Topic,
			commit.PartitionKey,
			[]byte(commit.EventValueBytes),
			headersJSON,
			commit.MaxPublicationAttempts,
			commit.PublicationDeadline.Seconds(),
		); err != nil {
			return err
		}

		if s.hooks != nil && s.hooks.AfterT4OutboxInsert != nil {
			if err := s.hooks.AfterT4OutboxInsert(ctx); err != nil {
				return err
			}
		}

		newActual, err := checkedAddInt64(capActual, addedBytes)
		if err != nil {
			return err
		}
		newReserved, err := checkedSubInt64(capReserved, jobReserved)
		if err != nil {
			return err
		}
		if commit.MaxLogicalBytes > 0 {
			totalLogical, err := checkedAddInt64(newActual, newReserved)
			if err != nil {
				return err
			}
			if totalLogical > commit.MaxLogicalBytes {
				return application.ErrCapacityExceeded
			}
		}

		if _, err := tx.Exec(ctx, `
			UPDATE eventworks.jobs
			   SET status = 'PUBLISH_PENDING',
			       lease_owner = NULL,
			       lease_until = NULL,
			       reserved_bytes = 0,
			       committed_bytes = $2,
			       failure_code = NULL,
			       failure_retryable = NULL,
			       updated_at = clock_timestamp()
			 WHERE id = $1`,
			commit.JobID.String(), addedBytes,
		); err != nil {
			return err
		}

		if s.hooks != nil && s.hooks.AfterT4JobUpdate != nil {
			if err := s.hooks.AfterT4JobUpdate(ctx); err != nil {
				return err
			}
		}

		// Record PROCESSED timeline milestone followed by PUBLISH_PENDING durable transition.
		if _, err := tx.Exec(ctx, `
			INSERT INTO eventworks.job_history (job_id, event_id, transition, reason, attempt, fence)
			VALUES
				($1, $2, 'PROCESSED', 'result_validated', $3, $4),
				($1, $2, 'PUBLISH_PENDING', 'outbox_committed', $3, $4)`,
			commit.JobID.String(), commit.EventID.String(), attTotal, commit.LeaseFence,
		); err != nil {
			return err
		}

		// active_jobs remains unchanged until PR05 T7 receipt-backed completion.
		if _, err := tx.Exec(ctx, `
			UPDATE eventworks.capacity
			   SET actual_logical_bytes = $1,
			       reserved_logical_bytes = $2,
			       updated_at = clock_timestamp()
			 WHERE id = 1`,
			newActual, newReserved,
		); err != nil {
			return err
		}

		if s.hooks != nil && s.hooks.AfterT4HistoryAndCapacityBeforeCommit != nil {
			if err := s.hooks.AfterT4HistoryAndCapacityBeforeCommit(ctx); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}

	if s.hooks != nil && s.hooks.AfterT4CommitAmbiguous != nil {
		if err := s.hooks.AfterT4CommitAmbiguous(ctx); err != nil {
			return fmt.Errorf("simulated T4 commit ambiguity: %w", application.ErrAmbiguousCommit)
		}
	}
	return nil
}

// ReconcileResultCommit binds ambiguous T4 reconciliation to the exact attempted
// event_id and result bytes (F06), distinguishing confirmation of this exact attempt
// from completion by a different valid attempt or an unresolved transaction.
func (s *Store) ReconcileResultCommit(
	ctx context.Context,
	jobID domain.JobID,
	expectedEventID domain.EventID,
	expectedResultBytes json.RawMessage,
) (application.ResultCommitReconciliation, error) {
	if err := jobID.Validate(); err != nil {
		return application.ResultCommitReconciliation{}, fmt.Errorf("job id: %w", application.ErrInvalidInput)
	}
	if err := expectedEventID.Validate(); err != nil {
		return application.ResultCommitReconciliation{}, fmt.Errorf("event id: %w", application.ErrInvalidInput)
	}
	opCtx, cancel := s.withOpTimeout(ctx)
	defer cancel()

	var (
		status     string
		storedRes  []byte
		storedEvID string
	)
	err := s.pool.QueryRow(opCtx, `
		SELECT j.status, r.data_bytes, p.event_id
		FROM eventworks.jobs j
		JOIN eventworks.results r ON r.job_id = j.id
		JOIN eventworks.publications p ON p.job_id = j.id
		WHERE j.id = $1
		  AND j.status IN ('PUBLISH_PENDING', 'PUBLISH_RETRYING', 'PUBLISH_FAILED', 'COMPLETED')`,
		jobID.String(),
	).Scan(&status, &storedRes, &storedEvID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return application.ResultCommitReconciliation{
				Status: application.ResultReconcileUnresolved,
			}, nil
		}
		return application.ResultCommitReconciliation{}, mapPgError(err)
	}
	parsedEvID, err := domain.ParseEventID(storedEvID)
	if err != nil {
		return application.ResultCommitReconciliation{}, fmt.Errorf("stored event_id invalid: %w", application.ErrInvalidState)
	}
	// Post-T4 valid job states include PUBLISH_PENDING (PR04) and future PR05 publication states.
	if parsedEvID == expectedEventID && bytes.Equal(storedRes, expectedResultBytes) {
		return application.ResultCommitReconciliation{
			Status:           application.ResultReconcileConfirmedSameAttempt,
			CommittedEventID: parsedEvID,
		}, nil
	}
	return application.ResultCommitReconciliation{
		Status:           application.ResultReconcileCommittedByOtherAttempt,
		CommittedEventID: parsedEvID,
	}, nil
}

// RecordProcessingFailure executes fenced T5 processing failure handling,
// transitioning either to PROCESS_RETRYING (with DB-time backoff) or to
// PROCESSING_FAILED (releasing active slot & reserved bytes while retaining input bytes).
func (s *Store) RecordProcessingFailure(ctx context.Context, fail application.ProcessingFailureCommit) (application.ProcessingFailureResult, error) {
	if err := fail.JobID.Validate(); err != nil {
		return application.ProcessingFailureResult{}, fmt.Errorf("job id: %w", application.ErrInvalidInput)
	}
	if len(fail.LeaseOwner) == 0 || fail.LeaseFence <= 0 {
		return application.ProcessingFailureResult{}, application.ErrStaleLease
	}
	code := sanitizeShortCode(fail.FailureCode, "PROCESSING_ERROR", 64)
	reason := sanitizeShortCode(fail.Reason, code, 256)
	backoff := fail.Backoff
	if backoff < 0 {
		backoff = 0
	}

	var out application.ProcessingFailureResult
	err := s.runInTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		// Global Lock #1: capacity row FIRST.
		var capActive, capActual, capReserved int64
		if err := tx.QueryRow(ctx, `
			SELECT active_jobs, actual_logical_bytes, reserved_logical_bytes
			FROM eventworks.capacity
			WHERE id = 1
			FOR UPDATE`,
		).Scan(&capActive, &capActual, &capReserved); err != nil {
			return err
		}

		// Global Lock #3: lock job row FIRST, then evaluate post-lock clock_timestamp().
		var (
			status      string
			owner       *string
			fence       int64
			leaseUntil  *time.Time
			attTotal    int
			genAtt      int
			maxAtt      int
			deadline    time.Time
			jobReserved int64
			dbNow       time.Time
		)
		err := tx.QueryRow(ctx, `
			SELECT status, lease_owner, lease_fence, lease_until,
			       process_attempt_total, process_generation_attempt, max_attempts,
			       processing_deadline, reserved_bytes
			FROM eventworks.jobs
			WHERE id = $1
			FOR UPDATE`,
			fail.JobID.String(),
		).Scan(&status, &owner, &fence, &leaseUntil, &attTotal, &genAtt, &maxAtt, &deadline, &jobReserved)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return application.ErrNotFound
			}
			return err
		}
		if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&dbNow); err != nil {
			return err
		}

		if status != string(domain.JobStateProcessing) ||
			owner == nil || *owner != fail.LeaseOwner ||
			fence != fail.LeaseFence ||
			leaseUntil == nil || !leaseUntil.After(dbNow) {
			return application.ErrStaleLease
		}

		nextAt := dbNow.Add(backoff)
		terminal := !fail.Retryable || genAtt >= maxAtt || !nextAt.Before(deadline)
		if !terminal {
			if _, err := tx.Exec(ctx, `
				UPDATE eventworks.jobs
				   SET status = 'PROCESS_RETRYING',
				       lease_owner = NULL,
				       lease_until = NULL,
				       next_at = clock_timestamp() + make_interval(secs => $2),
				       failure_code = $3,
				       failure_retryable = true,
				       updated_at = clock_timestamp()
				 WHERE id = $1`,
				fail.JobID.String(), backoff.Seconds(), code,
			); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO eventworks.job_history (job_id, transition, reason, attempt, fence)
				VALUES ($1, 'PROCESS_RETRYING', $2, $3, $4)`,
				fail.JobID.String(), reason, attTotal, fence,
			); err != nil {
				return err
			}
			out = application.ProcessingFailureResult{
				Terminal: false,
				NewState: domain.JobStateProcessRetrying,
			}
			return nil
		}

		newActive, err := checkedSubInt64(capActive, 1)
		if err != nil {
			return err
		}
		newReserved, err := checkedSubInt64(capReserved, jobReserved)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			UPDATE eventworks.jobs
			   SET status = 'PROCESSING_FAILED',
			       lease_owner = NULL,
			       lease_until = NULL,
			       reserved_bytes = 0,
			       failure_code = $2,
			       failure_retryable = $3,
			       updated_at = clock_timestamp()
			 WHERE id = $1`,
			fail.JobID.String(), code, fail.Retryable,
		); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			UPDATE eventworks.capacity
			   SET active_jobs = $1,
			       reserved_logical_bytes = $2,
			       updated_at = clock_timestamp()
			 WHERE id = 1`,
			newActive, newReserved,
		); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO eventworks.job_history (job_id, transition, reason, attempt, fence)
			VALUES ($1, 'PROCESSING_FAILED', $2, $3, $4)`,
			fail.JobID.String(), reason, attTotal, fence,
		); err != nil {
			return err
		}
		out = application.ProcessingFailureResult{
			Terminal: true,
			NewState: domain.JobStateProcessingFailed,
		}
		return nil
	})
	if err != nil {
		return application.ProcessingFailureResult{}, err
	}
	return out, nil
}

// ReapExpiredAndExhausted performs a bounded DB-time scan that recovers expired
// PROCESSING leases (when budget & deadline remain), terminalizes expired
// PROCESSING leases with exhausted budget/deadline, and terminalizes pre-claim
// exhausted ACCEPTED/PROCESS_RETRYING jobs without incrementing attempts.
// Valid unexpired leases are never modified.
func (s *Store) ReapExpiredAndExhausted(ctx context.Context, limit int) (application.ReapResult, error) {
	if limit < 1 {
		return application.ReapResult{}, fmt.Errorf("reap limit must be >= 1: %w", application.ErrInvalidConfig)
	}
	var res application.ReapResult

	err := s.runInTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		// Section 11: Reset attempt-local result on every retry.
		res = application.ReapResult{}
		// Global Lock #1: capacity row FIRST.
		var capActive, capActual, capReserved int64
		if err := tx.QueryRow(ctx, `
			SELECT active_jobs, actual_logical_bytes, reserved_logical_bytes
			FROM eventworks.capacity
			WHERE id = 1
			FOR UPDATE`,
		).Scan(&capActive, &capActual, &capReserved); err != nil {
			return err
		}

		rows, err := tx.Query(ctx, `
			SELECT id, status, process_attempt_total, process_generation_attempt,
			       max_attempts, processing_deadline, lease_fence, lease_until,
			       reserved_bytes, clock_timestamp()
			FROM eventworks.jobs
			WHERE (
				status = 'PROCESSING' AND lease_until <= clock_timestamp()
			) OR (
				status IN ('ACCEPTED', 'PROCESS_RETRYING')
				AND (processing_deadline <= clock_timestamp() OR process_generation_attempt >= max_attempts)
			)
			ORDER BY updated_at ASC, id ASC
			LIMIT $1
			FOR UPDATE SKIP LOCKED`,
			limit,
		)
		if err != nil {
			return err
		}

		type reapRow struct {
			id          string
			status      string
			attTotal    int
			genAtt      int
			maxAtt      int
			deadline    time.Time
			fence       int64
			leaseUntil  *time.Time
			jobReserved int64
			dbNow       time.Time
		}
		var targets []reapRow
		for rows.Next() {
			var r reapRow
			if err := rows.Scan(
				&r.id, &r.status, &r.attTotal, &r.genAtt,
				&r.maxAtt, &r.deadline, &r.fence, &r.leaseUntil,
				&r.jobReserved, &r.dbNow,
			); err != nil {
				rows.Close()
				return err
			}
			targets = append(targets, r)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()

		var dbNow time.Time
		if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&dbNow); err != nil {
			return err
		}

		capChanged := false
		for _, t := range targets {
			t.dbNow = dbNow
			switch t.status {
			case string(domain.JobStateProcessing):
				if t.leaseUntil == nil || t.leaseUntil.After(t.dbNow) {
					continue
				}
				if t.genAtt < t.maxAtt && t.deadline.After(t.dbNow) {
					// Recover expired claim back to PROCESS_RETRYING; capacity unchanged.
					if _, err := tx.Exec(ctx, `
						UPDATE eventworks.jobs
						   SET status = 'PROCESS_RETRYING',
						       lease_owner = NULL,
						       lease_until = NULL,
						       next_at = clock_timestamp(),
						       failure_code = 'LEASE_EXPIRED_RECOVERED',
						       failure_retryable = true,
						       updated_at = clock_timestamp()
						 WHERE id = $1`,
						t.id,
					); err != nil {
						return err
					}
					if _, err := tx.Exec(ctx, `
						INSERT INTO eventworks.job_history (job_id, transition, reason, attempt, fence)
						VALUES ($1, 'PROCESS_RETRYING', 'lease_expired_recovered', $2, $3)`,
						t.id, t.attTotal, t.fence,
					); err != nil {
						return err
					}
					res.RecoveredExpiredCount++
				} else {
					// Expired claim with exhausted budget or deadline -> PROCESSING_FAILED.
					capActive, err = checkedSubInt64(capActive, 1)
					if err != nil {
						return err
					}
					capReserved, err = checkedSubInt64(capReserved, t.jobReserved)
					if err != nil {
						return err
					}
					capChanged = true
					if _, err := tx.Exec(ctx, `
						UPDATE eventworks.jobs
						   SET status = 'PROCESSING_FAILED',
						       lease_owner = NULL,
						       lease_until = NULL,
						       reserved_bytes = 0,
						       failure_code = 'LEASE_EXPIRED_EXHAUSTED',
						       failure_retryable = true,
						       updated_at = clock_timestamp()
						 WHERE id = $1`,
						t.id,
					); err != nil {
						return err
					}
					if _, err := tx.Exec(ctx, `
						INSERT INTO eventworks.job_history (job_id, transition, reason, attempt, fence)
						VALUES ($1, 'PROCESSING_FAILED', 'lease_expired_exhausted', $2, $3)`,
						t.id, t.attTotal, t.fence,
					); err != nil {
						return err
					}
					res.FailedExpiredCount++
				}

			case string(domain.JobStateAccepted), string(domain.JobStateProcessRetrying):
				if t.deadline.After(t.dbNow) && t.genAtt < t.maxAtt {
					continue
				}
				code := "PROCESSING_DEADLINE_EXHAUSTED"
				if t.genAtt >= t.maxAtt {
					code = "PROCESSING_BUDGET_EXHAUSTED"
				}
				capActive, err = checkedSubInt64(capActive, 1)
				if err != nil {
					return err
				}
				capReserved, err = checkedSubInt64(capReserved, t.jobReserved)
				if err != nil {
					return err
				}
				capChanged = true
				// Pre-claim exhaustion NEVER increments attempt counters or generation.
				if _, err := tx.Exec(ctx, `
					UPDATE eventworks.jobs
					   SET status = 'PROCESSING_FAILED',
					       reserved_bytes = 0,
					       failure_code = $2,
					       failure_retryable = true,
					       updated_at = clock_timestamp()
					 WHERE id = $1`,
					t.id, code,
				); err != nil {
					return err
				}
				if _, err := tx.Exec(ctx, `
					INSERT INTO eventworks.job_history (job_id, transition, reason, attempt, fence)
					VALUES ($1, 'PROCESSING_FAILED', 'pre_claim_exhausted', $2, $3)`,
					t.id, t.attTotal, t.fence,
				); err != nil {
					return err
				}
				res.FailedPreClaimCount++
			}
		}

		if capChanged {
			if _, err := tx.Exec(ctx, `
				UPDATE eventworks.capacity
				   SET active_jobs = $1,
				       reserved_logical_bytes = $2,
				       updated_at = clock_timestamp()
				 WHERE id = 1`,
				capActive, capReserved,
			); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return application.ReapResult{}, err
	}
	return res, nil
}

// RequeueProcessing executes T9 authorized operator processing requeue:
// requires PROCESSING_FAILED, retryable cause, no existing result/outbox,
// reacquires capacity, increments process_generation, resets only generation
// attempts and deadline, preserves process_attempt_total, and appends audit history.
func (s *Store) RequeueProcessing(ctx context.Context, req application.ProcessingRequeueRequest) (application.JobSnapshot, error) {
	if err := req.JobID.Validate(); err != nil {
		return application.JobSnapshot{}, fmt.Errorf("job id: %w", application.ErrInvalidInput)
	}
	if err := req.Actor.Validate(); err != nil {
		return application.JobSnapshot{}, err
	}
	if req.NewDeadline < time.Second || req.ReservedBytes < 0 || req.MaxActiveJobs < 1 || req.MaxLogicalBytes < 1 {
		return application.JobSnapshot{}, fmt.Errorf("invalid requeue bounds: %w", application.ErrInvalidConfig)
	}
	reason := sanitizeShortCode(req.Reason, "operator_requeue", 256)

	var out application.JobSnapshot
	err := s.runInTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		// Section 11: Reset attempt-local result on every retry.
		out = application.JobSnapshot{}
		// Global Lock #1: capacity row FIRST, reading shared durable integrity gate (F09).
		var capActive, capActual, capReserved int64
		var integrityBlocked bool
		if err := tx.QueryRow(ctx, `
			SELECT active_jobs, actual_logical_bytes, reserved_logical_bytes, integrity_blocked
			FROM eventworks.capacity
			WHERE id = 1
			FOR UPDATE`,
		).Scan(&capActive, &capActual, &capReserved, &integrityBlocked); err != nil {
			return err
		}
		if integrityBlocked {
			return application.ErrCapacityDrift
		}

		// Global Lock #3: lock job row.
		var (
			issuer    string
			subject   string
			pipeStr   string
			revStr    string
			status    string
			corrStr   string
			attTotal  int
			curGen    int
			fence     int64
			retryable *bool
			createdAt time.Time
		)
		err := tx.QueryRow(ctx, `
			SELECT principal_issuer, principal_subject, pipeline_id, pipeline_revision,
			       status, correlation_id, process_attempt_total, process_generation, lease_fence,
			       failure_retryable, created_at
			FROM eventworks.jobs
			WHERE id = $1
			FOR UPDATE`,
			req.JobID.String(),
		).Scan(&issuer, &subject, &pipeStr, &revStr, &status, &corrStr, &attTotal, &curGen, &fence, &retryable, &createdAt)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return application.ErrNotFound
			}
			return err
		}

		if status != string(domain.JobStateProcessingFailed) || retryable == nil || !*retryable {
			return application.ErrInvalidState
		}
		if curGen >= application.MaxRetryGeneration {
			return fmt.Errorf("processing generation ceiling reached: %w", application.ErrInvalidState)
		}
		if req.ExpectedGeneration > 0 && curGen != req.ExpectedGeneration {
			return fmt.Errorf("expected processing generation %d does not match current generation %d: %w",
				req.ExpectedGeneration, curGen, application.ErrStaleGeneration)
		}
		newGen := curGen + 1

		// Verify no result or publication already exists.
		var hasArtifacts bool
		if err := tx.QueryRow(ctx, `
			SELECT EXISTS(SELECT 1 FROM eventworks.results WHERE job_id = $1)
			    OR EXISTS(SELECT 1 FROM eventworks.publications WHERE job_id = $1)`,
			req.JobID.String(),
		).Scan(&hasArtifacts); err != nil {
			return err
		}
		if hasArtifacts {
			return application.ErrInvalidState
		}

		// Reacquire active slot & output/event byte reservation under capacity ceiling.
		newActive, err := checkedAddInt64(capActive, 1)
		if err != nil {
			return err
		}
		if newActive > req.MaxActiveJobs {
			return application.ErrCapacityExceeded
		}
		newReserved, err := checkedAddInt64(capReserved, req.ReservedBytes)
		if err != nil {
			return err
		}
		totalLogical, err := checkedAddInt64(capActual, newReserved)
		if err != nil {
			return err
		}
		if totalLogical > req.MaxLogicalBytes {
			return application.ErrCapacityExceeded
		}

		var updatedAt time.Time
		if err := tx.QueryRow(ctx, `
			UPDATE eventworks.jobs
			   SET status = 'PROCESS_RETRYING',
			       process_generation = $4,
			       process_generation_attempt = 0,
			       processing_deadline = clock_timestamp() + make_interval(secs => $2),
			       next_at = clock_timestamp(),
			       reserved_bytes = $3,
			       failure_code = NULL,
			       failure_retryable = NULL,
			       updated_at = clock_timestamp()
			 WHERE id = $1
			 RETURNING updated_at`,
			req.JobID.String(), req.NewDeadline.Seconds(), req.ReservedBytes, newGen,
		).Scan(&updatedAt); err != nil {
			return err
		}

		if _, err := tx.Exec(ctx, `
			UPDATE eventworks.capacity
			   SET active_jobs = $1,
			       reserved_logical_bytes = $2,
			       updated_at = clock_timestamp()
			 WHERE id = 1`,
			newActive, newReserved,
		); err != nil {
			return err
		}

		var auditIDVal *string
		if req.AuditID != "" {
			if err := req.AuditID.Validate(); err != nil {
				return err
			}
			a := req.AuditID.String()
			auditIDVal = &a
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO eventworks.job_history (
				job_id, transition, actor_issuer, actor_subject, reason, audit_id, generation, attempt, fence
			) VALUES ($1, 'PROCESS_RETRYING', $2, $3, $4, $5, $6, $7, $8)`,
			req.JobID.String(), req.Actor.Issuer(), req.Actor.Subject(), reason, auditIDVal, newGen, attTotal, fence,
		); err != nil {
			return err
		}

		snap, _, err := buildJobSnapshotAndOwner(
			req.JobID.String(), issuer, subject, pipeStr, revStr,
			string(domain.JobStateProcessRetrying), corrStr,
			createdAt, updatedAt, attTotal, 0, nil,
		)
		if err != nil {
			return err
		}
		snap.ProcessingGeneration = newGen
		out = snap
		return nil
	})
	if err == nil && s.hooks != nil && s.hooks.AfterRequeueProcessingCommitAmbiguous != nil {
		if hookErr := s.hooks.AfterRequeueProcessingCommitAmbiguous(ctx); hookErr != nil {
			return application.JobSnapshot{}, fmt.Errorf("simulated T9 processing requeue commit ambiguity: %w", application.ErrAmbiguousCommit)
		}
	}
	if err != nil {
		return application.JobSnapshot{}, err
	}
	return out, nil
}

// GetCapacity returns the persisted singleton logical capacity counters and
// the shared durable integrity gate state (F09).
func (s *Store) GetCapacity(ctx context.Context) (application.CapacitySnapshot, error) {
	opCtx, cancel := s.withOpTimeout(ctx)
	defer cancel()

	var snap application.CapacitySnapshot
	err := s.pool.QueryRow(opCtx, `
		SELECT active_jobs, actual_logical_bytes, reserved_logical_bytes,
		       integrity_blocked, integrity_blocked_at, integrity_checked_at, updated_at
		FROM eventworks.capacity
		WHERE id = 1`,
	).Scan(
		&snap.ActiveJobs,
		&snap.ActualLogicalBytes,
		&snap.ReservedLogicalBytes,
		&snap.IntegrityBlocked,
		&snap.IntegrityBlockedAt,
		&snap.IntegrityCheckedAt,
		&snap.UpdatedAt,
	)
	if err != nil {
		return application.CapacitySnapshot{}, mapPgError(err)
	}
	if snap.IntegrityBlockedAt != nil {
		t := snap.IntegrityBlockedAt.UTC()
		snap.IntegrityBlockedAt = &t
	}
	snap.IntegrityCheckedAt = snap.IntegrityCheckedAt.UTC()
	snap.UpdatedAt = snap.UpdatedAt.UTC()
	return snap, nil
}

// ReconcileCapacity acquires Global Lock #1 (capacity id=1 FOR UPDATE) so it
// observes a 100% consistent snapshot across concurrent capacity mutations,
// recomputes active slots, authoritative stored BYTEA totals (jobs.input_bytes,
// results.data_bytes, publications.value_bytes), AND independent expected
// reservations derived from each job's immutable pipeline_revisions snapshot
// and lifecycle state, while verifying required/prohibited result & publication
// artifact presence invariants (F09/F10).
//
// Shared durable integrity gate semantics (F09):
//   - On any discrepancy, while STILL holding the capacity lock, it durably
//     commits integrity_blocked=TRUE without modifying accounting counters, then
//     returns ErrCapacityDrift. All Store instances and restarted processes see
//     the blocked state immediately; T1 new admissions and T9 requeues fail
//     closed with ErrCapacityDrift while authorized historical replays (200) and
//     conflicts (409) remain resolvable, and already-admitted T4/T5/reaper drain
//     operations may proceed without stalling active leases.
//   - If ReconcileCapacity itself cannot complete (DB error/timeout), it fails
//     without clearing any existing integrity_blocked state.
//   - Only after authorized out-of-band repair and a subsequent passing
//     ReconcileCapacity does the transaction commit integrity_blocked=FALSE.
func (s *Store) ReconcileCapacity(ctx context.Context) (application.CapacityDriftReport, error) {
	var report application.CapacityDriftReport
	err := s.runInTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		report = application.CapacityDriftReport{}
		// Global Lock #1: serialize against all T1/T4/T5/Reaper/T9 capacity mutations.
		if err := tx.QueryRow(ctx, `
			SELECT active_jobs, actual_logical_bytes, reserved_logical_bytes,
			       integrity_blocked, integrity_blocked_at, integrity_checked_at, updated_at
			FROM eventworks.capacity
			WHERE id = 1
			FOR UPDATE`,
		).Scan(
			&report.Persisted.ActiveJobs,
			&report.Persisted.ActualLogicalBytes,
			&report.Persisted.ReservedLogicalBytes,
			&report.Persisted.IntegrityBlocked,
			&report.Persisted.IntegrityBlockedAt,
			&report.Persisted.IntegrityCheckedAt,
			&report.Persisted.UpdatedAt,
		); err != nil {
			return err
		}
		if report.Persisted.IntegrityBlockedAt != nil {
			t := report.Persisted.IntegrityBlockedAt.UTC()
			report.Persisted.IntegrityBlockedAt = &t
		}
		report.Persisted.IntegrityCheckedAt = report.Persisted.IntegrityCheckedAt.UTC()
		report.Persisted.UpdatedAt = report.Persisted.UpdatedAt.UTC()

		var (
			activeCount         int64
			inputBytesSum       int64
			resultBytesSum      int64
			pubBytesSum         int64
			expectedReservedSum int64
			perJobMismatch      int64
			dbNow               time.Time
		)
		// F10: Recompute expected reservations independently from immutable pipeline_revisions
		// + lifecycle state, and verify result/publication artifact presence invariants.
		if err := tx.QueryRow(ctx, `
			SELECT
				COUNT(*) FILTER (WHERE j.status NOT IN ('PROCESSING_FAILED', 'PUBLISH_FAILED', 'COMPLETED')),
				COALESCE(SUM(octet_length(j.input_bytes)), 0),
				COALESCE(SUM(COALESCE(octet_length(r.data_bytes), 0)), 0),
				COALESCE(SUM(COALESCE(octet_length(p.value_bytes), 0)), 0),
				COALESCE(SUM(
					CASE
						WHEN j.status IN ('ACCEPTED', 'PROCESSING', 'PROCESS_RETRYING')
							THEN pr.max_result_bytes + pr.max_event_value_bytes
						ELSE 0
					END
				), 0),
				COUNT(*) FILTER (
					WHERE j.input_bytes_len <> octet_length(j.input_bytes)
					   OR j.committed_bytes <> (COALESCE(octet_length(r.data_bytes), 0) + COALESCE(octet_length(p.value_bytes), 0))
					   OR j.reserved_bytes <> (
							CASE
								WHEN j.status IN ('ACCEPTED', 'PROCESSING', 'PROCESS_RETRYING')
									THEN pr.max_result_bytes + pr.max_event_value_bytes
								ELSE 0
							END
					   )
					   OR (j.status IN ('ACCEPTED', 'PROCESSING', 'PROCESS_RETRYING', 'PROCESSING_FAILED') AND (r.job_id IS NOT NULL OR p.job_id IS NOT NULL))
					   OR (j.status IN ('PUBLISH_PENDING', 'PUBLISH_RETRYING', 'PUBLISH_FAILED', 'COMPLETED') AND (r.job_id IS NULL OR p.job_id IS NULL))
					   OR (j.status = 'COMPLETED' AND (p.state IS DISTINCT FROM 'ACKED' OR p.ack_topic IS NULL OR p.ack_topic <> p.topic OR p.ack_partition IS NULL OR p.ack_partition < 0 OR p.ack_offset IS NULL OR p.ack_offset < 0 OR p.ack_at IS NULL))
					   OR (p.state = 'ACKED' AND j.status <> 'COMPLETED')
					   OR (p.state IS NOT NULL AND p.state <> 'ACKED' AND (p.ack_topic IS NOT NULL OR p.ack_partition IS NOT NULL OR p.ack_offset IS NOT NULL OR p.ack_at IS NOT NULL))
					   OR (j.status = 'PUBLISH_FAILED' AND p.state IS DISTINCT FROM 'FAILED')
					   OR (p.state = 'FAILED' AND j.status <> 'PUBLISH_FAILED')
					   OR (j.status = 'PUBLISH_PENDING' AND p.state NOT IN ('PENDING', 'SENDING'))
					   OR (j.status = 'PUBLISH_RETRYING' AND p.state NOT IN ('RETRYING', 'SENDING'))
					   OR (p.failure_code = 'CORRUPT_PUBLICATION_ARTIFACT')
				),
				clock_timestamp()
			FROM eventworks.jobs j
			JOIN eventworks.pipeline_revisions pr
			  ON pr.pipeline_id = j.pipeline_id AND pr.revision = j.pipeline_revision
			LEFT JOIN eventworks.results r ON r.job_id = j.id
			LEFT JOIN eventworks.publications p ON p.job_id = j.id`,
		).Scan(
			&activeCount,
			&inputBytesSum,
			&resultBytesSum,
			&pubBytesSum,
			&expectedReservedSum,
			&perJobMismatch,
			&dbNow,
		); err != nil {
			return err
		}

		actualOut, err := checkedAddInt64(resultBytesSum, pubBytesSum)
		if err != nil {
			return err
		}
		actualTotal, err := checkedAddInt64(inputBytesSum, actualOut)
		if err != nil {
			return err
		}

		report.Recomputed = application.CapacitySnapshot{
			ActiveJobs:           activeCount,
			ActualLogicalBytes:   actualTotal,
			ReservedLogicalBytes: expectedReservedSum,
			UpdatedAt:            dbNow.UTC(),
		}
		report.PerJobMismatchCount = perJobMismatch
		report.Consistent = perJobMismatch == 0 &&
			report.Persisted.ActiveJobs == report.Recomputed.ActiveJobs &&
			report.Persisted.ActualLogicalBytes == report.Recomputed.ActualLogicalBytes &&
			report.Persisted.ReservedLogicalBytes == report.Recomputed.ReservedLogicalBytes

		// F09: Persist the shared integrity gate state INSIDE the capacity lock before commit.
		// Never silently repair accounting counters; return nil from runInTx so the
		// integrity_blocked=TRUE flag actually commits durably across all instances!
		if !report.Consistent {
			var blockedAt, checkedAt time.Time
			if err := tx.QueryRow(ctx, `
				UPDATE eventworks.capacity
				   SET integrity_blocked = TRUE,
				       integrity_blocked_at = COALESCE(integrity_blocked_at, clock_timestamp()),
				       integrity_checked_at = clock_timestamp(),
				       updated_at = clock_timestamp()
				 WHERE id = 1
				 RETURNING integrity_blocked_at, integrity_checked_at`,
			).Scan(&blockedAt, &checkedAt); err != nil {
				return err
			}
			bUTC := blockedAt.UTC()
			report.Persisted.IntegrityBlocked = true
			report.Persisted.IntegrityBlockedAt = &bUTC
			report.Persisted.IntegrityCheckedAt = checkedAt.UTC()
			return nil
		}

		var checkedAt time.Time
		if err := tx.QueryRow(ctx, `
			UPDATE eventworks.capacity
			   SET integrity_blocked = FALSE,
			       integrity_blocked_at = NULL,
			       integrity_checked_at = clock_timestamp(),
			       updated_at = clock_timestamp()
			 WHERE id = 1
			 RETURNING integrity_checked_at`,
		).Scan(&checkedAt); err != nil {
			return err
		}
		report.Persisted.IntegrityBlocked = false
		report.Persisted.IntegrityBlockedAt = nil
		report.Persisted.IntegrityCheckedAt = checkedAt.UTC()
		return nil
	})
	if err != nil {
		return application.CapacityDriftReport{}, err
	}
	if !report.Consistent {
		return report, application.ErrCapacityDrift
	}
	return report, nil
}

func validateResultCommit(c application.ResultAndOutboxCommit) error {
	if err := c.JobID.Validate(); err != nil {
		return fmt.Errorf("job id: %w", application.ErrInvalidInput)
	}
	if len(c.LeaseOwner) == 0 || c.LeaseFence <= 0 {
		return application.ErrStaleLease
	}
	if err := c.Processor.Validate(); err != nil {
		return fmt.Errorf("processor: %w", application.ErrInvalidConfig)
	}
	if len(c.ResultBytes) < 2 || len(c.OutputSchemaDigest) != 64 {
		return fmt.Errorf("result payload or digest invalid: %w", application.ErrInvalidInput)
	}
	if err := c.EventID.Validate(); err != nil {
		return fmt.Errorf("event id: %w", application.ErrInvalidInput)
	}
	if len(c.Topic) == 0 || len(c.Topic) > 249 {
		return fmt.Errorf("topic invalid: %w", application.ErrInvalidConfig)
	}
	if len(c.PartitionKey) == 0 || len(c.PartitionKey) > 256 {
		return fmt.Errorf("partition key invalid: %w", application.ErrInvalidInput)
	}
	if len(c.EventValueBytes) < 2 {
		return fmt.Errorf("event value bytes invalid: %w", application.ErrInvalidInput)
	}
	if c.MaxPublicationAttempts < 1 || c.PublicationDeadline < time.Second {
		return fmt.Errorf("publication policy invalid: %w", application.ErrInvalidConfig)
	}
	return nil
}

func sanitizeShortCode(raw, fallback string, maxLen int) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return fallback
	}
	var b strings.Builder
	for i := 0; i < len(trimmed) && b.Len() < maxLen; i++ {
		c := trimmed[i]
		if c >= 0x20 && c <= 0x7e {
			b.WriteByte(c)
		}
	}
	if b.Len() == 0 {
		return fallback
	}
	return b.String()
}
