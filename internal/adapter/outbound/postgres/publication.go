package postgres

import (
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
	_ application.PublicationStore         = (*Store)(nil)
	_ application.ScopedPublicationClaimer = (*Store)(nil)
)

// ClaimPublications is the explicit unscoped direct-store/test seam for T6
// publication claiming. Production business runtimes must use ClaimPublicationsScoped
// with approved destination topics (Decision R / F09).
func (s *Store) ClaimPublications(ctx context.Context, leaseOwner string, limit int, leaseDuration time.Duration) ([]application.PublicationClaim, error) {
	return s.ClaimPublicationsScoped(ctx, leaseOwner, limit, leaseDuration, application.PublicationClaimEligibility{
		AllowUnscopedForTest: true,
	})
}

// ClaimPublicationsScoped executes T6 fenced publication claiming strictly respecting
// global lock order (jobs -> publications -> job_history).
// When !eligibility.AllowUnscopedForTest, filters strictly by approved destination
// topics BEFORE applying LIMIT and BEFORE mutating attempt counters or leases (Decision R / F09).
//
// F12 Corrupt Publication Isolation:
//   - A malformed persisted publication artifact NEVER enters the returned claims and
//     NEVER reaches Kafka.
//   - Corrupt rows in a mixed batch do NOT roll back healthy claims in the same batch
//     or indefinitely poison the queue.
//   - Detected corrupt rows are isolated in a separate short transaction under exact
//     global lock order (capacity -> jobs -> publications -> job_history):
//     eventworks.capacity.integrity_blocked is durably latched TRUE, the corrupt row
//     is transitioned to FAILED / PUBLISH_FAILED (failure_code='CORRUPT_PUBLICATION_ARTIFACT',
//     failure_retryable=FALSE), active_jobs is decremented consistently, and immutable
//     event bytes are preserved untouched for forensic inspection and authorized repair.
func (s *Store) ClaimPublicationsScoped(
	ctx context.Context,
	leaseOwner string,
	limit int,
	leaseDuration time.Duration,
	eligibility application.PublicationClaimEligibility,
) ([]application.PublicationClaim, error) {
	if len(leaseOwner) == 0 || len(leaseOwner) > 128 || strings.TrimSpace(leaseOwner) != leaseOwner {
		return nil, fmt.Errorf("invalid publication lease owner: %w", application.ErrInvalidConfig)
	}
	if limit < 1 || leaseDuration < 100*time.Millisecond {
		return nil, fmt.Errorf("invalid publication claim limit or lease duration: %w", application.ErrInvalidConfig)
	}
	if err := eligibility.Validate(); err != nil {
		return nil, err
	}

	var (
		scoped        = !eligibility.AllowUnscopedForTest
		allowedTopics []string
		allowedSet    map[string]struct{}
	)
	if scoped {
		allowedTopics = make([]string, 0, len(eligibility.AllowedTopics))
		allowedSet = make(map[string]struct{}, len(eligibility.AllowedTopics))
		for _, t := range eligibility.AllowedTopics {
			if _, dup := allowedSet[t]; dup {
				continue
			}
			allowedSet[t] = struct{}{}
			allowedTopics = append(allowedTopics, t)
		}
	}

	type corruptTarget struct {
		jobID   string
		eventID string
	}

	var claims []application.PublicationClaim
	var corruptRows []corruptTarget

	err := s.runInTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		claims = claims[:0]
		corruptRows = corruptRows[:0]

		// Lock jobs FIRST via FOR UPDATE OF j SKIP LOCKED (matches global lock order: jobs -> publications).
		// Enforce exact F05 paired states: PUBLISH_PENDING <-> PENDING|SENDING, PUBLISH_RETRYING <-> RETRYING|SENDING.
		var (
			rows pgx.Rows
			err  error
		)
		if scoped {
			rows, err = tx.Query(ctx, `
				SELECT j.id, j.status, j.pipeline_id, j.created_at, p.event_id
				FROM eventworks.jobs j
				JOIN eventworks.publications p ON p.job_id = j.id
				WHERE p.topic = ANY($2::text[])
				  AND j.status IN ('PUBLISH_PENDING', 'PUBLISH_RETRYING')
				  AND EXISTS (SELECT 1 FROM eventworks.results r WHERE r.job_id = j.id)
				  AND p.ack_at IS NULL
				  AND p.deadline > clock_timestamp()
				  AND p.generation_attempt < p.max_attempts
				  AND (
				      (j.status = 'PUBLISH_PENDING' AND p.state = 'PENDING' AND p.next_at <= clock_timestamp())
				      OR (j.status = 'PUBLISH_RETRYING' AND p.state = 'RETRYING' AND p.next_at <= clock_timestamp())
				      OR (p.state = 'SENDING' AND p.lease_until <= clock_timestamp())
				  )
				ORDER BY p.next_at ASC, p.created_at ASC, p.event_id ASC
				LIMIT $1
				FOR UPDATE OF j SKIP LOCKED`,
				limit, allowedTopics,
			)
		} else {
			rows, err = tx.Query(ctx, `
				SELECT j.id, j.status, j.pipeline_id, j.created_at, p.event_id
				FROM eventworks.jobs j
				JOIN eventworks.publications p ON p.job_id = j.id
				WHERE j.status IN ('PUBLISH_PENDING', 'PUBLISH_RETRYING')
				  AND EXISTS (SELECT 1 FROM eventworks.results r WHERE r.job_id = j.id)
				  AND p.ack_at IS NULL
				  AND p.deadline > clock_timestamp()
				  AND p.generation_attempt < p.max_attempts
				  AND (
				      (j.status = 'PUBLISH_PENDING' AND p.state = 'PENDING' AND p.next_at <= clock_timestamp())
				      OR (j.status = 'PUBLISH_RETRYING' AND p.state = 'RETRYING' AND p.next_at <= clock_timestamp())
				      OR (p.state = 'SENDING' AND p.lease_until <= clock_timestamp())
				  )
				ORDER BY p.next_at ASC, p.created_at ASC, p.event_id ASC
				LIMIT $1
				FOR UPDATE OF j SKIP LOCKED`,
				limit,
			)
		}
		if err != nil {
			return err
		}
		type candPair struct {
			jobID        string
			jobStatus    string
			pipelineID   string
			jobCreatedAt time.Time
			eventID      string
		}
		var cands []candPair
		for rows.Next() {
			var c candPair
			if err := rows.Scan(&c.jobID, &c.jobStatus, &c.pipelineID, &c.jobCreatedAt, &c.eventID); err != nil {
				rows.Close()
				return err
			}
			cands = append(cands, c)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()

		leaseSecs := leaseDuration.Seconds()
		for _, cand := range cands {
			// Lock paired publication row SECOND, then read post-lock clock_timestamp().
			var (
				prevState  string
				topic      string
				partKey    []byte
				valBytes   []byte
				headersRaw []byte
				gen        int
				genAtt     int
				maxAtt     int
				deadline   time.Time
				nextAt     time.Time
				leaseUntil *time.Time
				ackAt      *time.Time
				dbNow      time.Time
			)
			err := tx.QueryRow(ctx, `
				SELECT state, topic, partition_key, value_bytes, headers,
				       generation, generation_attempt, max_attempts,
				       deadline, next_at, lease_until, ack_at
				FROM eventworks.publications
				WHERE event_id = $1 AND job_id = $2
				FOR UPDATE`,
				cand.eventID, cand.jobID,
			).Scan(&prevState, &topic, &partKey, &valBytes, &headersRaw,
				&gen, &genAtt, &maxAtt, &deadline, &nextAt, &leaseUntil, &ackAt)
			if err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					continue
				}
				return err
			}
			if scoped {
				if _, ok := allowedSet[topic]; !ok {
					continue
				}
			}
			if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&dbNow); err != nil {
				return err
			}
			if ackAt != nil || !deadline.After(dbNow) || genAtt >= maxAtt {
				continue
			}
			eligible := false
			switch prevState {
			case string(domain.PublicationStatePending):
				eligible = cand.jobStatus == string(domain.JobStatePublishPending) && !nextAt.After(dbNow)
			case string(domain.PublicationStateRetrying):
				eligible = cand.jobStatus == string(domain.JobStatePublishRetrying) && !nextAt.After(dbNow)
			case string(domain.PublicationStateSending):
				eligible = leaseUntil != nil && !leaseUntil.After(dbNow)
			}
			if !eligible {
				continue
			}

			// F05/F12: Validate persisted publication artifact & envelope identity BEFORE mutating state.
			// Corrupt rows are skipped here (preserving healthy claims in the batch) and isolated
			// in a dedicated capacity-locked transaction immediately after commit so they never
			// reach Kafka and never poison unrelated healthy work.
			rec, validErr := buildValidatedPublicationRecord(cand.eventID, cand.jobID, topic, partKey, valBytes, headersRaw)
			if validErr != nil {
				corruptRows = append(corruptRows, corruptTarget{jobID: cand.jobID, eventID: cand.eventID})
				continue
			}

			var (
				newFence int64
				newUntil time.Time
				attTotal int
				newGenAt int
			)
			if err := tx.QueryRow(ctx, `
				UPDATE eventworks.publications
				   SET state = 'SENDING',
				       lease_owner = $3,
				       lease_fence = lease_fence + 1,
				       lease_until = LEAST(clock_timestamp() + make_interval(secs => $4), deadline),
				       attempt_total = attempt_total + 1,
				       generation_attempt = generation_attempt + 1,
				       updated_at = clock_timestamp()
				 WHERE event_id = $1 AND job_id = $2
				 RETURNING lease_fence, lease_until, attempt_total, generation_attempt`,
				cand.eventID, cand.jobID, leaseOwner, leaseSecs,
			).Scan(&newFence, &newUntil, &attTotal, &newGenAt); err != nil {
				return err
			}

			recovered := prevState == string(domain.PublicationStateSending)
			transition := "SENDING"
			reason := "publication_claimed"
			if recovered {
				transition = "PUBLICATION_RECOVERED"
				reason = "expired_publication_lease_reclaimed"
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO eventworks.job_history (job_id, event_id, transition, reason, attempt, fence)
				VALUES ($1, $2, $3, $4, $5, $6)`,
				cand.jobID, cand.eventID, transition, reason, attTotal, newFence,
			); err != nil {
				return err
			}

			pipeID, _ := domain.ParsePipelineID(cand.pipelineID)
			claims = append(claims, application.PublicationClaim{
				Record:                    rec,
				Pipeline:                  pipeID,
				JobCreatedAt:              cand.jobCreatedAt.UTC(),
				AttemptTotal:              attTotal,
				Generation:                gen,
				GenerationAttempt:         newGenAt,
				MaxAttempts:               maxAtt,
				LeaseOwner:                leaseOwner,
				LeaseFence:                newFence,
				LeaseUntil:                newUntil.UTC(),
				Deadline:                  deadline.UTC(),
				DBNow:                     dbNow.UTC(),
				RecoveredFromExpiredLease: recovered,
			})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	// F12/F13: Isolate any detected corrupt publications under exact global lock order
	// (capacity -> jobs -> publications -> job_history), latching the shared integrity
	// gate durably WITHOUT mutating or regenerating immutable event bytes.
	//
	// F13 Outcome Preservation Invariants:
	//   - Never discard an isolation transaction error.
	//   - Explicitly distinguish confirmed isolation, confirmed rollback, and ambiguous
	//     commit outcome (with one bounded post-ambiguity reconciliation read).
	//   - Never report the shared integrity gate as latched unless durably confirmed.
	//   - Never discard already-committed healthy claims: if len(claims) > 0 and any
	//     isolation fails or is ambiguous, return (claims, isolationErr) so callers
	//     retain ownership of all committed healthy leases AND observe the failure.
	if len(corruptRows) > 0 {
		var (
			rolledBackErrs []error
			ambiguousErrs  []error
			noOpErrs       []error
			confirmedCount int
		)
		for _, ct := range corruptRows {
			outcome, isoErr := s.isolateCorruptPublication(ctx, ct.jobID, ct.eventID)
			switch outcome {
			case corruptIsolationConfirmed:
				confirmedCount++
			case corruptIsolationAmbiguous:
				ambiguousErrs = append(ambiguousErrs, isoErr)
			case corruptIsolationNoOp:
				noOpErrs = append(noOpErrs, isoErr)
			default:
				rolledBackErrs = append(rolledBackErrs, isoErr)
			}
		}

		// Surface truthful isolation failures, ambiguities, and no-ops WITHOUT discarding committed healthy claims.
		if len(ambiguousErrs) > 0 || len(rolledBackErrs) > 0 || len(noOpErrs) > 0 {
			var parts []error
			if len(ambiguousErrs) > 0 {
				parts = append(parts, fmt.Errorf(
					"corrupt publication detected (not claimed) with ambiguous isolation outcome; shared integrity gate status unconfirmed (%d confirmed, %d ambiguous, %d rolled back, %d no-op): %w",
					confirmedCount, len(ambiguousErrs), len(rolledBackErrs), len(noOpErrs), errors.Join(ambiguousErrs...),
				))
			}
			if len(rolledBackErrs) > 0 {
				parts = append(parts, fmt.Errorf(
					"corrupt publication detected (not claimed) but isolation rolled back; shared integrity gate NOT confirmed latched (%d confirmed, %d rolled back, %d no-op): %w",
					confirmedCount, len(rolledBackErrs), len(noOpErrs), errors.Join(rolledBackErrs...),
				))
			}
			if len(noOpErrs) > 0 {
				parts = append(parts, fmt.Errorf(
					"corrupt publication detected (not claimed) but isolation transaction committed as no-op; artifact isolation and shared integrity gate NOT confirmed (%d confirmed, %d no-op): %w",
					confirmedCount, len(noOpErrs), errors.Join(noOpErrs...),
				))
			}
			return claims, errors.Join(parts...)
		}

		if len(claims) == 0 {
			return nil, fmt.Errorf("corrupt publication artifact confirmed isolated and shared integrity gate latched: %w", application.ErrInvalidState)
		}
	}
	return claims, nil
}

type corruptIsolationOutcome int

const (
	corruptIsolationConfirmed corruptIsolationOutcome = iota
	corruptIsolationRolledBack
	corruptIsolationAmbiguous
	corruptIsolationNoOp
)

func buildValidatedPublicationRecord(eventIDStr, jobIDStr, topic string, partKey, valBytes, headersRaw []byte) (application.PublicationRecord, error) {
	evID, err := domain.ParseEventID(eventIDStr)
	if err != nil {
		return application.PublicationRecord{}, err
	}
	jID, err := domain.ParseJobID(jobIDStr)
	if err != nil {
		return application.PublicationRecord{}, err
	}
	var headers map[string]string
	if len(headersRaw) > 0 {
		if err := json.Unmarshal(headersRaw, &headers); err != nil {
			return application.PublicationRecord{}, err
		}
	}
	return application.NewPublicationRecord(evID, jID, topic, partKey, valBytes, headers)
}

// isolateCorruptPublication executes a dedicated transaction in exact global lock order
// (capacity -> jobs -> publications -> job_history) to durably latch the shared
// integrity gate (eventworks.capacity.integrity_blocked=TRUE) and transition ONLY the
// corrupt publication into non-retryable terminal FAILED / PUBLISH_FAILED while
// preserving immutable event bytes untouched and preventing double-decrement of
// active_jobs across retries (F12/F13/F13-A).
func (s *Store) isolateCorruptPublication(ctx context.Context, jobIDStr, eventIDStr string) (corruptIsolationOutcome, error) {
	if s.hooks != nil && s.hooks.BeforeCorruptIsolation != nil {
		if err := s.hooks.BeforeCorruptIsolation(ctx); err != nil {
			return corruptIsolationRolledBack, err
		}
	}

	var (
		txOutcome  corruptIsolationOutcome
		noOpReason string
	)
	err := s.runInTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		txOutcome = corruptIsolationNoOp
		noOpReason = ""

		// Global Lock #1: capacity row FIRST.
		var capActive int64
		if err := tx.QueryRow(ctx, `
			SELECT active_jobs
			FROM eventworks.capacity
			WHERE id = 1
			FOR UPDATE`,
		).Scan(&capActive); err != nil {
			return err
		}

		// Global Lock #3: job row.
		var jobStatus string
		if err := tx.QueryRow(ctx, `SELECT status FROM eventworks.jobs WHERE id = $1 FOR UPDATE`, jobIDStr).Scan(&jobStatus); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				noOpReason = "job_row_not_found"
				return nil
			}
			return err
		}

		// Global Lock #4: publication row.
		var (
			pubState      string
			topic         string
			partKey       []byte
			valBytes      []byte
			headersRaw    []byte
			attTotal      int
			curFence      int64
			failCode      *string
			failRetryable *bool
		)
		if err := tx.QueryRow(ctx, `
			SELECT state, topic, partition_key, value_bytes, headers, attempt_total, lease_fence, failure_code, failure_retryable
			FROM eventworks.publications
			WHERE event_id = $1 AND job_id = $2
			FOR UPDATE`,
			eventIDStr, jobIDStr,
		).Scan(&pubState, &topic, &partKey, &valBytes, &headersRaw, &attTotal, &curFence, &failCode, &failRetryable); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				noOpReason = "publication_row_not_found"
				return nil
			}
			return err
		}

		// Already isolated as this exact corrupt artifact (e.g. concurrent worker or prior
		// ambiguous commit succeeded): idempotently ensure the shared integrity gate is
		// latched WITHOUT double-decrementing active_jobs or duplicating history.
		if jobStatus == string(domain.JobStatePublishFailed) &&
			pubState == string(domain.PublicationStateFailed) &&
			failCode != nil && *failCode == "CORRUPT_PUBLICATION_ARTIFACT" &&
			failRetryable != nil && !*failRetryable {
			if _, err := tx.Exec(ctx, `
				UPDATE eventworks.capacity
				   SET integrity_blocked = TRUE,
				       integrity_blocked_at = COALESCE(integrity_blocked_at, clock_timestamp()),
				       integrity_checked_at = clock_timestamp(),
				       updated_at = clock_timestamp()
				 WHERE id = 1`,
			); err != nil {
				return err
			}
			txOutcome = corruptIsolationConfirmed
			return nil
		}

		// Distinguish a no-op transaction (row left active publish state for a non-corrupt
		// reason or was repaired before isolation ran) from confirmed artifact isolation:
		// do NOT spuriously latch integrity_blocked or decrement active_jobs.
		if pubState == string(domain.PublicationStateAcked) || pubState == string(domain.PublicationStateFailed) {
			noOpReason = fmt.Sprintf("publication_already_%s", pubState)
			return nil
		}
		if jobStatus != string(domain.JobStatePublishPending) && jobStatus != string(domain.JobStatePublishRetrying) {
			noOpReason = fmt.Sprintf("job_status_%s_not_active_publish", jobStatus)
			return nil
		}
		if _, err := buildValidatedPublicationRecord(eventIDStr, jobIDStr, topic, partKey, valBytes, headersRaw); err == nil {
			noOpReason = "publication_artifact_no_longer_corrupt"
			return nil
		}

		// Active corrupt artifact verified under locks: atomically latch the shared integrity
		// gate, transition job/publication to CORRUPT_PUBLICATION_ARTIFACT, append history,
		// and decrement active_jobs once while preserving immutable value_bytes untouched.
		if _, err := tx.Exec(ctx, `
			UPDATE eventworks.capacity
			   SET integrity_blocked = TRUE,
			       integrity_blocked_at = COALESCE(integrity_blocked_at, clock_timestamp()),
			       integrity_checked_at = clock_timestamp(),
			       updated_at = clock_timestamp()
			 WHERE id = 1`,
		); err != nil {
			return err
		}

		if s.hooks != nil && s.hooks.AfterCorruptGateUpdateBeforeCommit != nil {
			if err := s.hooks.AfterCorruptGateUpdateBeforeCommit(ctx); err != nil {
				return err
			}
		}

		pubTag, err := tx.Exec(ctx, `
			UPDATE eventworks.publications
			   SET state = 'FAILED',
			       lease_owner = NULL,
			       lease_until = NULL,
			       failure_code = 'CORRUPT_PUBLICATION_ARTIFACT',
			       failure_retryable = FALSE,
			       updated_at = clock_timestamp()
			 WHERE event_id = $1 AND job_id = $2
			   AND state IN ('PENDING', 'RETRYING', 'SENDING')`,
			eventIDStr, jobIDStr,
		)
		if err != nil {
			return err
		}
		if pubTag.RowsAffected() != 1 {
			return fmt.Errorf("corrupt publication %s unexpectedly left active state during isolation: %w", eventIDStr, application.ErrInvalidState)
		}

		jobTag, err := tx.Exec(ctx, `
			UPDATE eventworks.jobs
			   SET status = 'PUBLISH_FAILED',
			       failure_code = 'CORRUPT_PUBLICATION_ARTIFACT',
			       failure_retryable = FALSE,
			       updated_at = clock_timestamp()
			 WHERE id = $1
			   AND status IN ('PUBLISH_PENDING', 'PUBLISH_RETRYING')`,
			jobIDStr,
		)
		if err != nil {
			return err
		}
		if jobTag.RowsAffected() != 1 {
			return fmt.Errorf("corrupt publication job %s unexpectedly left active publish state during isolation: %w", jobIDStr, application.ErrInvalidState)
		}

		if _, err := tx.Exec(ctx, `
			INSERT INTO eventworks.job_history (job_id, event_id, transition, reason, attempt, fence)
			VALUES ($1, $2, 'PUBLISH_FAILED', 'corrupt_immutable_publication_isolated', $3, $4)`,
			jobIDStr, eventIDStr, attTotal, curFence,
		); err != nil {
			return err
		}

		if capActive > 0 {
			if _, err := tx.Exec(ctx, `
				UPDATE eventworks.capacity
				   SET active_jobs = active_jobs - 1,
				       updated_at = clock_timestamp()
				 WHERE id = 1`,
			); err != nil {
				return err
			}
		}
		txOutcome = corruptIsolationConfirmed
		return nil
	})
	if err == nil && s.hooks != nil && s.hooks.AfterCorruptIsolationCommitAmbiguous != nil {
		if hookErr := s.hooks.AfterCorruptIsolationCommitAmbiguous(ctx); hookErr != nil {
			err = fmt.Errorf("simulated corrupt isolation commit ambiguity: %w", application.ErrAmbiguousCommit)
		}
	}
	if err == nil {
		if txOutcome == corruptIsolationConfirmed {
			return corruptIsolationConfirmed, nil
		}
		return corruptIsolationNoOp, fmt.Errorf("corrupt publication isolation committed as no-op (%s); artifact isolation and shared integrity gate not confirmed", noOpReason)
	}
	if errors.Is(err, application.ErrAmbiguousCommit) {
		return s.reconcileCorruptIsolation(ctx, jobIDStr, eventIDStr)
	}
	return corruptIsolationRolledBack, err
}

// reconcileCorruptIsolation performs one bounded read after an ambiguous isolation
// commit acknowledgement to determine whether the isolation & shared integrity gate
// actually committed durably, or remains genuinely ambiguous (F13/F13-A).
//
// F13-A Invariant: Observing PENDING, RETRYING, SENDING, or any other unisolated
// state via an ordinary read after an uncertain commit does NOT authoritatively
// prove rollback; the outcome remains corruptIsolationAmbiguous wrapping
// application.ErrAmbiguousCommit.
func (s *Store) reconcileCorruptIsolation(ctx context.Context, jobIDStr, eventIDStr string) (corruptIsolationOutcome, error) {
	if s.hooks != nil && s.hooks.BeforeCorruptIsolationReconcile != nil {
		if err := s.hooks.BeforeCorruptIsolationReconcile(ctx); err != nil {
			return corruptIsolationAmbiguous, fmt.Errorf("%w (reconciliation failed: %v)", application.ErrAmbiguousCommit, err)
		}
	}
	opCtx, cancel := s.withOpTimeout(ctx)
	defer cancel()

	var (
		integrityBlocked bool
		jobStatus        string
		pubState         string
		failCode         *string
		failRetryable    *bool
	)
	err := s.pool.QueryRow(opCtx, `
		SELECT c.integrity_blocked, j.status, p.state, p.failure_code, p.failure_retryable
		FROM eventworks.capacity c
		JOIN eventworks.jobs j ON j.id = $1
		JOIN eventworks.publications p ON p.event_id = $2 AND p.job_id = j.id
		WHERE c.id = 1`,
		jobIDStr, eventIDStr,
	).Scan(&integrityBlocked, &jobStatus, &pubState, &failCode, &failRetryable)
	if err != nil {
		return corruptIsolationAmbiguous, fmt.Errorf("%w (reconciliation read failed: %v)", application.ErrAmbiguousCommit, sanitizePgError(err))
	}
	if integrityBlocked &&
		jobStatus == string(domain.JobStatePublishFailed) &&
		pubState == string(domain.PublicationStateFailed) &&
		failCode != nil && *failCode == "CORRUPT_PUBLICATION_ARTIFACT" &&
		failRetryable != nil && !*failRetryable {
		return corruptIsolationConfirmed, nil
	}
	return corruptIsolationAmbiguous, fmt.Errorf(
		"%w (post-ambiguity read observed unresolved state job=%s pub=%s integrity_blocked=%t; rollback not authoritatively established)",
		application.ErrAmbiguousCommit, jobStatus, pubState, integrityBlocked,
	)
}

// RenewPublicationLease executes fenced T6 publication renewal locking jobs then
// publications, reading post-lock clock_timestamp(), rejecting expired leases or
// deadlines, and capping lease_until by deadline.
func (s *Store) RenewPublicationLease(
	ctx context.Context,
	eventID domain.EventID,
	jobID domain.JobID,
	leaseOwner string,
	fence int64,
	leaseDuration time.Duration,
) (time.Time, error) {
	if err := eventID.Validate(); err != nil {
		return time.Time{}, fmt.Errorf("event id: %w", application.ErrInvalidInput)
	}
	if err := jobID.Validate(); err != nil {
		return time.Time{}, fmt.Errorf("job id: %w", application.ErrInvalidInput)
	}
	if len(leaseOwner) == 0 || fence <= 0 || leaseDuration < 100*time.Millisecond {
		return time.Time{}, application.ErrStaleLease
	}

	var newUntil time.Time
	err := s.runInTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		newUntil = time.Time{}
		// Global Lock #3: job row FIRST.
		var jobStatus string
		err := tx.QueryRow(ctx, `SELECT status FROM eventworks.jobs WHERE id = $1 FOR UPDATE`, jobID.String()).Scan(&jobStatus)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return application.ErrStaleLease
			}
			return err
		}
		// Global Lock #4: publication row SECOND.
		var (
			state      string
			owner      *string
			curFence   int64
			leaseUntil *time.Time
			deadline   time.Time
			dbNow      time.Time
		)
		err = tx.QueryRow(ctx, `
			SELECT state, lease_owner, lease_fence, lease_until, deadline
			FROM eventworks.publications
			WHERE event_id = $1 AND job_id = $2
			FOR UPDATE`,
			eventID.String(), jobID.String(),
		).Scan(&state, &owner, &curFence, &leaseUntil, &deadline)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return application.ErrStaleLease
			}
			return err
		}
		if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&dbNow); err != nil {
			return err
		}
		if (jobStatus != string(domain.JobStatePublishPending) && jobStatus != string(domain.JobStatePublishRetrying)) ||
			state != string(domain.PublicationStateSending) ||
			owner == nil || *owner != leaseOwner ||
			curFence != fence ||
			leaseUntil == nil || !leaseUntil.After(dbNow) ||
			!deadline.After(dbNow) {
			return application.ErrStaleLease
		}

		if err := tx.QueryRow(ctx, `
			UPDATE eventworks.publications
			   SET lease_until = LEAST(clock_timestamp() + make_interval(secs => $3), deadline),
			       updated_at  = clock_timestamp()
			 WHERE event_id = $1 AND job_id = $2
			 RETURNING lease_until`,
			eventID.String(), jobID.String(), leaseDuration.Seconds(),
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

// CommitPublicationReceipt executes atomic T7 under global lock ordering
// (capacity -> jobs -> publications -> job_history):
// validates post-lock owner, fence, unexpired lease & deadline, matching topic,
// paired job/result/publication state, persists ACK receipt, sets publication ACKED
// and job COMPLETED, appends history, and releases exactly one active job slot
// without modifying retained logical bytes or clearing capacity.integrity_blocked.
// On confirmed commit, returns the authoritative persisted COMPLETED job_history.at
// timestamp (a durable T7 transition-time proxy, not exact physical WAL fsync time) (F04-A).
func (s *Store) CommitPublicationReceipt(ctx context.Context, commit application.PublicationReceiptCommit) (application.PublicationReceiptCommitResult, error) {
	if err := commit.EventID.Validate(); err != nil {
		return application.PublicationReceiptCommitResult{}, fmt.Errorf("event id: %w", application.ErrInvalidInput)
	}
	if err := commit.JobID.Validate(); err != nil {
		return application.PublicationReceiptCommitResult{}, fmt.Errorf("job id: %w", application.ErrInvalidInput)
	}
	if len(commit.LeaseOwner) == 0 || commit.LeaseFence <= 0 {
		return application.PublicationReceiptCommitResult{}, application.ErrStaleLease
	}
	if err := commit.Receipt.Validate(); err != nil {
		return application.PublicationReceiptCommitResult{}, err
	}

	var completedAt time.Time
	err := s.runInTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		// Global Lock #1: capacity row FIRST (never clears integrity_blocked during T7).
		var capActive int64
		if err := tx.QueryRow(ctx, `
			SELECT active_jobs
			FROM eventworks.capacity
			WHERE id = 1
			FOR UPDATE`,
		).Scan(&capActive); err != nil {
			return err
		}

		// Global Lock #3: job row.
		var jobStatusStr string
		err := tx.QueryRow(ctx, `
			SELECT status
			FROM eventworks.jobs
			WHERE id = $1
			FOR UPDATE`,
			commit.JobID.String(),
		).Scan(&jobStatusStr)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return application.ErrNotFound
			}
			return err
		}

		// Global Lock #4: publication row.
		var (
			pubStateStr string
			storedTopic string
			owner       *string
			curFence    int64
			leaseUntil  *time.Time
			deadline    time.Time
			attTotal    int
			ackAt       *time.Time
			dbNow       time.Time
		)
		err = tx.QueryRow(ctx, `
			SELECT state, topic, lease_owner, lease_fence, lease_until, deadline, attempt_total, ack_at
			FROM eventworks.publications
			WHERE event_id = $1 AND job_id = $2
			FOR UPDATE`,
			commit.EventID.String(), commit.JobID.String(),
		).Scan(&pubStateStr, &storedTopic, &owner, &curFence, &leaseUntil, &deadline, &attTotal, &ackAt)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return application.ErrNotFound
			}
			return err
		}
		if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&dbNow); err != nil {
			return err
		}

		// Verify required immutable processing result exists.
		var hasResult bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM eventworks.results WHERE job_id = $1)`, commit.JobID.String()).Scan(&hasResult); err != nil {
			return err
		}
		if !hasResult {
			return fmt.Errorf("missing processing result for T7 completion: %w", application.ErrInvalidState)
		}

		// Do not overwrite an already-committed receipt; stale ownership returns ErrStaleLease.
		if ackAt != nil || pubStateStr != string(domain.PublicationStateSending) ||
			owner == nil || *owner != commit.LeaseOwner ||
			curFence != commit.LeaseFence ||
			leaseUntil == nil || !leaseUntil.After(dbNow) ||
			!deadline.After(dbNow) {
			return application.ErrStaleLease
		}

		// Receipt destination MUST match immutable persisted topic.
		if commit.Receipt.Topic != storedTopic {
			return fmt.Errorf("receipt topic %q does not match stored topic %q: %w",
				commit.Receipt.Topic, storedTopic, application.ErrInvalidState)
		}

		// Enforce canonical domain state transitions (reusing internal/domain guards).
		jobState, err := domain.ParseJobState(jobStatusStr)
		if err != nil {
			return fmt.Errorf("stored job state: %w", application.ErrInvalidState)
		}
		pubState, err := domain.ParsePublicationState(pubStateStr)
		if err != nil {
			return fmt.Errorf("stored publication state: %w", application.ErrInvalidState)
		}
		if err := domain.ValidatePublicationTransition(
			pubState,
			domain.PublicationStateAcked,
			domain.PubTransitionAckedWithReceipt,
			domain.PublicationTransitionGuard{
				HasCurrentFence:  true,
				LeaseActive:      true,
				ReceiptCommitted: true,
			},
		); err != nil {
			return fmt.Errorf("illegal publication transition: %w", application.ErrInvalidState)
		}
		if err := domain.ValidateJobTransition(
			jobState,
			domain.JobStateCompleted,
			domain.JobTransitionPublishReceiptCommitted,
			domain.JobTransitionGuard{
				HasCurrentFence:  true,
				LeaseActive:      true,
				ReceiptCommitted: true,
			},
		); err != nil {
			return fmt.Errorf("illegal job transition: %w", application.ErrInvalidState)
		}

		// Checked single active-slot release (reject negative capacity).
		newActive, err := checkedSubInt64(capActive, 1)
		if err != nil {
			return err
		}

		if s.hooks != nil && s.hooks.BeforeT7ReceiptUpdate != nil {
			if err := s.hooks.BeforeT7ReceiptUpdate(ctx); err != nil {
				return err
			}
		}

		if _, err := tx.Exec(ctx, `
			UPDATE eventworks.publications
			   SET state = 'ACKED',
			       lease_owner = NULL,
			       lease_until = NULL,
			       ack_topic = $3,
			       ack_partition = $4,
			       ack_offset = $5,
			       ack_at = $6,
			       failure_code = NULL,
			       failure_retryable = NULL,
			       updated_at = clock_timestamp()
			 WHERE event_id = $1 AND job_id = $2`,
			commit.EventID.String(),
			commit.JobID.String(),
			commit.Receipt.Topic,
			commit.Receipt.Partition,
			commit.Receipt.Offset,
			commit.Receipt.AckedAt.UTC(),
		); err != nil {
			return err
		}

		if s.hooks != nil && s.hooks.AfterT7ReceiptUpdate != nil {
			if err := s.hooks.AfterT7ReceiptUpdate(ctx); err != nil {
				return err
			}
		}

		if _, err := tx.Exec(ctx, `
			UPDATE eventworks.jobs
			   SET status = 'COMPLETED',
			       failure_code = NULL,
			       failure_retryable = NULL,
			       updated_at = clock_timestamp()
			 WHERE id = $1`,
			commit.JobID.String(),
		); err != nil {
			return err
		}

		if s.hooks != nil && s.hooks.AfterT7JobComplete != nil {
			if err := s.hooks.AfterT7JobComplete(ctx); err != nil {
				return err
			}
		}

		if err := tx.QueryRow(ctx, `
			INSERT INTO eventworks.job_history (job_id, event_id, transition, reason, attempt, fence)
			VALUES ($1, $2, 'COMPLETED', 'broker_ack_receipt', $3, $4)
			RETURNING at`,
			commit.JobID.String(), commit.EventID.String(), attTotal, curFence,
		).Scan(&completedAt); err != nil {
			return err
		}

		if s.hooks != nil && s.hooks.AfterT7HistoryInsert != nil {
			if err := s.hooks.AfterT7HistoryInsert(ctx); err != nil {
				return err
			}
		}

		// Release exactly one active slot; retained logical bytes and integrity_blocked stay untouched!
		if _, err := tx.Exec(ctx, `
			UPDATE eventworks.capacity
			   SET active_jobs = $1,
			       updated_at = clock_timestamp()
			 WHERE id = 1`,
			newActive,
		); err != nil {
			return err
		}

		if s.hooks != nil && s.hooks.AfterT7CapacityUpdateBeforeCommit != nil {
			if err := s.hooks.AfterT7CapacityUpdateBeforeCommit(ctx); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return application.PublicationReceiptCommitResult{}, err
	}

	if s.hooks != nil && s.hooks.AfterT7CommitAmbiguous != nil {
		if err := s.hooks.AfterT7CommitAmbiguous(ctx); err != nil {
			return application.PublicationReceiptCommitResult{}, fmt.Errorf("simulated T7 commit ambiguity: %w", application.ErrAmbiguousCommit)
		}
	}
	return application.PublicationReceiptCommitResult{CompletedAt: completedAt.UTC()}, nil
}

// ReconcilePublicationReceipt reconciles an ambiguous T7 SQL commit using exact
// event identity and expected broker receipt (topic, partition, offset).
func (s *Store) ReconcilePublicationReceipt(
	ctx context.Context,
	jobID domain.JobID,
	expectedEventID domain.EventID,
	expected application.PublishReceipt,
) (application.PublicationReceiptReconciliation, error) {
	if err := jobID.Validate(); err != nil {
		return application.PublicationReceiptReconciliation{}, fmt.Errorf("job id: %w", application.ErrInvalidInput)
	}
	if err := expectedEventID.Validate(); err != nil {
		return application.PublicationReceiptReconciliation{}, fmt.Errorf("event id: %w", application.ErrInvalidInput)
	}
	opCtx, cancel := s.withOpTimeout(ctx)
	defer cancel()

	var (
		storedEvID  string
		ackTopic    string
		ackPart     int32
		ackOff      int64
		ackAt       time.Time
		completedAt time.Time
	)
	err := s.pool.QueryRow(opCtx, `
		SELECT p.event_id, p.ack_topic, p.ack_partition, p.ack_offset, p.ack_at,
		       COALESCE(
		           (SELECT h.at FROM eventworks.job_history h
		             WHERE h.job_id = j.id AND h.transition = 'COMPLETED'
		             ORDER BY h.id DESC LIMIT 1),
		           j.updated_at
		       ) AS completed_at
		FROM eventworks.jobs j
		JOIN eventworks.publications p ON p.job_id = j.id
		WHERE j.id = $1
		  AND j.status = 'COMPLETED'
		  AND p.state = 'ACKED'
		  AND p.ack_topic IS NOT NULL
		  AND p.ack_partition IS NOT NULL
		  AND p.ack_offset IS NOT NULL
		  AND p.ack_at IS NOT NULL`,
		jobID.String(),
	).Scan(&storedEvID, &ackTopic, &ackPart, &ackOff, &ackAt, &completedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return application.PublicationReceiptReconciliation{
				Status: application.PublicationReconcileUnresolved,
			}, nil
		}
		return application.PublicationReceiptReconciliation{}, mapPgError(err)
	}
	storedReceipt := application.PublishReceipt{
		Topic:     ackTopic,
		Partition: ackPart,
		Offset:    ackOff,
		AckedAt:   ackAt.UTC(),
	}
	if storedEvID == expectedEventID.String() &&
		ackTopic == expected.Topic &&
		ackPart == expected.Partition &&
		ackOff == expected.Offset {
		return application.PublicationReceiptReconciliation{
			Status:      application.PublicationReconcileConfirmedSameReceipt,
			Receipt:     storedReceipt,
			CompletedAt: completedAt.UTC(),
		}, nil
	}
	return application.PublicationReceiptReconciliation{
		Status:      application.PublicationReconcileCommittedByOtherReceipt,
		Receipt:     storedReceipt,
		CompletedAt: completedAt.UTC(),
	}, nil
}

// RecordPublicationFailure executes fenced T8 failure handling under global lock
// order (capacity -> jobs -> publications -> job_history), transitioning to
// RETRYING/PUBLISH_RETRYING with DB-time backoff or terminal FAILED/PUBLISH_FAILED
// releasing exactly one active slot while preserving immutable event bytes.
func (s *Store) RecordPublicationFailure(ctx context.Context, fail application.PublicationFailureCommit) (application.PublicationFailureResult, error) {
	if err := fail.EventID.Validate(); err != nil {
		return application.PublicationFailureResult{}, fmt.Errorf("event id: %w", application.ErrInvalidInput)
	}
	if err := fail.JobID.Validate(); err != nil {
		return application.PublicationFailureResult{}, fmt.Errorf("job id: %w", application.ErrInvalidInput)
	}
	if len(fail.LeaseOwner) == 0 || fail.LeaseFence <= 0 {
		return application.PublicationFailureResult{}, application.ErrStaleLease
	}
	code := sanitizeShortCode(fail.FailureCode, "PUBLISH_ERROR", 64)
	reason := sanitizeShortCode(fail.Reason, code, 256)
	backoff := fail.Backoff
	if backoff < 0 {
		backoff = 0
	}

	var out application.PublicationFailureResult
	err := s.runInTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		out = application.PublicationFailureResult{}

		// Global Lock #1: capacity row FIRST.
		var capActive int64
		if err := tx.QueryRow(ctx, `SELECT active_jobs FROM eventworks.capacity WHERE id = 1 FOR UPDATE`).Scan(&capActive); err != nil {
			return err
		}
		// Global Lock #3: job row.
		var jobStatus string
		err := tx.QueryRow(ctx, `SELECT status FROM eventworks.jobs WHERE id = $1 FOR UPDATE`, fail.JobID.String()).Scan(&jobStatus)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return application.ErrNotFound
			}
			return err
		}
		// Global Lock #4: publication row + post-lock clock_timestamp().
		var (
			state      string
			owner      *string
			fence      int64
			leaseUntil *time.Time
			attTotal   int
			genAtt     int
			maxAtt     int
			deadline   time.Time
			dbNow      time.Time
		)
		err = tx.QueryRow(ctx, `
			SELECT state, lease_owner, lease_fence, lease_until,
			       attempt_total, generation_attempt, max_attempts, deadline
			FROM eventworks.publications
			WHERE event_id = $1 AND job_id = $2
			FOR UPDATE`,
			fail.EventID.String(), fail.JobID.String(),
		).Scan(&state, &owner, &fence, &leaseUntil, &attTotal, &genAtt, &maxAtt, &deadline)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return application.ErrNotFound
			}
			return err
		}
		if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&dbNow); err != nil {
			return err
		}

		if (jobStatus != string(domain.JobStatePublishPending) && jobStatus != string(domain.JobStatePublishRetrying)) ||
			state != string(domain.PublicationStateSending) ||
			owner == nil || *owner != fail.LeaseOwner ||
			fence != fail.LeaseFence ||
			leaseUntil == nil || !leaseUntil.After(dbNow) {
			return application.ErrStaleLease
		}

		nextAt := dbNow.Add(backoff)
		terminal := !fail.Retryable || genAtt >= maxAtt || !nextAt.Before(deadline)

		if !terminal {
			if _, err := tx.Exec(ctx, `
				UPDATE eventworks.publications
				   SET state = 'RETRYING',
				       lease_owner = NULL,
				       lease_until = NULL,
				       next_at = clock_timestamp() + make_interval(secs => $3),
				       failure_code = $4,
				       failure_retryable = true,
				       updated_at = clock_timestamp()
				 WHERE event_id = $1 AND job_id = $2`,
				fail.EventID.String(), fail.JobID.String(), backoff.Seconds(), code,
			); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `
				UPDATE eventworks.jobs
				   SET status = 'PUBLISH_RETRYING',
				       failure_code = $2,
				       failure_retryable = true,
				       updated_at = clock_timestamp()
				 WHERE id = $1`,
				fail.JobID.String(), code,
			); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO eventworks.job_history (job_id, event_id, transition, reason, attempt, fence)
				VALUES ($1, $2, 'PUBLISH_RETRYING', $3, $4, $5)`,
				fail.JobID.String(), fail.EventID.String(), reason, attTotal, fence,
			); err != nil {
				return err
			}
			out = application.PublicationFailureResult{
				Terminal:         false,
				PublicationState: domain.PublicationStateRetrying,
				JobState:         domain.JobStatePublishRetrying,
			}
			return nil
		}

		newActive, err := checkedSubInt64(capActive, 1)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			UPDATE eventworks.publications
			   SET state = 'FAILED',
			       lease_owner = NULL,
			       lease_until = NULL,
			       failure_code = $3,
			       failure_retryable = $4,
			       updated_at = clock_timestamp()
			 WHERE event_id = $1 AND job_id = $2`,
			fail.EventID.String(), fail.JobID.String(), code, fail.Retryable,
		); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			UPDATE eventworks.jobs
			   SET status = 'PUBLISH_FAILED',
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
			       updated_at = clock_timestamp()
			 WHERE id = 1`,
			newActive,
		); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO eventworks.job_history (job_id, event_id, transition, reason, attempt, fence)
			VALUES ($1, $2, 'PUBLISH_FAILED', $3, $4, $5)`,
			fail.JobID.String(), fail.EventID.String(), reason, attTotal, fence,
		); err != nil {
			return err
		}
		out = application.PublicationFailureResult{
			Terminal:         true,
			PublicationState: domain.PublicationStateFailed,
			JobState:         domain.JobStatePublishFailed,
		}
		return nil
	})
	if err != nil {
		return application.PublicationFailureResult{}, err
	}
	return out, nil
}

// ReapExpiredAndExhaustedPublications performs a bounded DB-time recovery scan
// under global lock order (capacity -> jobs -> publications -> job_history).
// Recovers expired SENDING leases when budget & deadline remain; terminalizes
// exhausted SENDING or pre-claim exhausted PENDING/RETRYING rows releasing one
// active slot per terminalized job; never modifies valid unexpired SENDING leases.
func (s *Store) ReapExpiredAndExhaustedPublications(ctx context.Context, limit int) (application.PublicationReapResult, error) {
	if limit < 1 {
		return application.PublicationReapResult{}, fmt.Errorf("reap limit must be >= 1: %w", application.ErrInvalidConfig)
	}

	var res application.PublicationReapResult
	err := s.runInTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		res = application.PublicationReapResult{}
		// Global Lock #1: capacity row FIRST.
		var capActive int64
		if err := tx.QueryRow(ctx, `SELECT active_jobs FROM eventworks.capacity WHERE id = 1 FOR UPDATE`).Scan(&capActive); err != nil {
			return err
		}

		// Lock jobs FIRST via FOR UPDATE OF j SKIP LOCKED.
		rows, err := tx.Query(ctx, `
			SELECT j.id, p.event_id
			FROM eventworks.jobs j
			JOIN eventworks.publications p ON p.job_id = j.id
			WHERE j.status IN ('PUBLISH_PENDING', 'PUBLISH_RETRYING')
			  AND (
			      (p.state = 'SENDING' AND p.lease_until <= clock_timestamp())
			      OR (
			          p.state IN ('PENDING', 'RETRYING')
			          AND (p.deadline <= clock_timestamp() OR p.generation_attempt >= p.max_attempts)
			      )
			  )
			ORDER BY p.updated_at ASC, p.event_id ASC
			LIMIT $1
			FOR UPDATE OF j SKIP LOCKED`,
			limit,
		)
		if err != nil {
			return err
		}
		type targetPair struct {
			jobID   string
			eventID string
		}
		var targets []targetPair
		for rows.Next() {
			var tp targetPair
			if err := rows.Scan(&tp.jobID, &tp.eventID); err != nil {
				rows.Close()
				return err
			}
			targets = append(targets, tp)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		rows.Close()

		capChanged := false
		for _, tp := range targets {
			var (
				state      string
				attTotal   int
				genAtt     int
				maxAtt     int
				deadline   time.Time
				fence      int64
				leaseUntil *time.Time
				dbNow      time.Time
			)
			err := tx.QueryRow(ctx, `
				SELECT state, attempt_total, generation_attempt, max_attempts,
				       deadline, lease_fence, lease_until
				FROM eventworks.publications
				WHERE event_id = $1 AND job_id = $2
				FOR UPDATE`,
				tp.eventID, tp.jobID,
			).Scan(&state, &attTotal, &genAtt, &maxAtt, &deadline, &fence, &leaseUntil)
			if err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					continue
				}
				return err
			}
			if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&dbNow); err != nil {
				return err
			}

			switch state {
			case string(domain.PublicationStateSending):
				if leaseUntil == nil || leaseUntil.After(dbNow) {
					continue
				}
				if genAtt < maxAtt && deadline.After(dbNow) {
					if _, err := tx.Exec(ctx, `
						UPDATE eventworks.publications
						   SET state = 'RETRYING',
						       lease_owner = NULL,
						       lease_until = NULL,
						       next_at = clock_timestamp(),
						       failure_code = 'PUBLICATION_LEASE_EXPIRED_RECOVERED',
						       failure_retryable = true,
						       updated_at = clock_timestamp()
						 WHERE event_id = $1 AND job_id = $2`,
						tp.eventID, tp.jobID,
					); err != nil {
						return err
					}
					if _, err := tx.Exec(ctx, `
						UPDATE eventworks.jobs
						   SET status = 'PUBLISH_RETRYING',
						       failure_code = 'PUBLICATION_LEASE_EXPIRED_RECOVERED',
						       failure_retryable = true,
						       updated_at = clock_timestamp()
						 WHERE id = $1`,
						tp.jobID,
					); err != nil {
						return err
					}
					if _, err := tx.Exec(ctx, `
						INSERT INTO eventworks.job_history (job_id, event_id, transition, reason, attempt, fence)
						VALUES ($1, $2, 'PUBLISH_RETRYING', 'publication_lease_expired_recovered', $3, $4)`,
						tp.jobID, tp.eventID, attTotal, fence,
					); err != nil {
						return err
					}
					res.RecoveredExpiredCount++
				} else {
					capActive, err = checkedSubInt64(capActive, 1)
					if err != nil {
						return err
					}
					capChanged = true
					if _, err := tx.Exec(ctx, `
						UPDATE eventworks.publications
						   SET state = 'FAILED',
						       lease_owner = NULL,
						       lease_until = NULL,
						       failure_code = 'PUBLICATION_LEASE_EXPIRED_EXHAUSTED',
						       failure_retryable = true,
						       updated_at = clock_timestamp()
						 WHERE event_id = $1 AND job_id = $2`,
						tp.eventID, tp.jobID,
					); err != nil {
						return err
					}
					if _, err := tx.Exec(ctx, `
						UPDATE eventworks.jobs
						   SET status = 'PUBLISH_FAILED',
						       failure_code = 'PUBLICATION_LEASE_EXPIRED_EXHAUSTED',
						       failure_retryable = true,
						       updated_at = clock_timestamp()
						 WHERE id = $1`,
						tp.jobID,
					); err != nil {
						return err
					}
					if _, err := tx.Exec(ctx, `
						INSERT INTO eventworks.job_history (job_id, event_id, transition, reason, attempt, fence)
						VALUES ($1, $2, 'PUBLISH_FAILED', 'publication_lease_expired_exhausted', $3, $4)`,
						tp.jobID, tp.eventID, attTotal, fence,
					); err != nil {
						return err
					}
					res.FailedExpiredCount++
				}

			case string(domain.PublicationStatePending), string(domain.PublicationStateRetrying):
				if deadline.After(dbNow) && genAtt < maxAtt {
					continue
				}
				code := "PUBLICATION_DEADLINE_EXHAUSTED"
				if genAtt >= maxAtt {
					code = "PUBLICATION_BUDGET_EXHAUSTED"
				}
				capActive, err = checkedSubInt64(capActive, 1)
				if err != nil {
					return err
				}
				capChanged = true
				if _, err := tx.Exec(ctx, `
					UPDATE eventworks.publications
					   SET state = 'FAILED',
					       failure_code = $3,
					       failure_retryable = true,
					       updated_at = clock_timestamp()
					 WHERE event_id = $1 AND job_id = $2`,
					tp.eventID, tp.jobID, code,
				); err != nil {
					return err
				}
				if _, err := tx.Exec(ctx, `
					UPDATE eventworks.jobs
					   SET status = 'PUBLISH_FAILED',
					       failure_code = $2,
					       failure_retryable = true,
					       updated_at = clock_timestamp()
					 WHERE id = $1`,
					tp.jobID, code,
				); err != nil {
					return err
				}
				if _, err := tx.Exec(ctx, `
					INSERT INTO eventworks.job_history (job_id, event_id, transition, reason, attempt, fence)
					VALUES ($1, $2, 'PUBLISH_FAILED', 'publication_pre_claim_exhausted', $3, $4)`,
					tp.jobID, tp.eventID, attTotal, fence,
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
				       updated_at = clock_timestamp()
				 WHERE id = 1`,
				capActive,
			); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return application.PublicationReapResult{}, err
	}
	return res, nil
}

// RequeuePublication executes authorized T9 publication-side requeue under global
// lock order (capacity -> jobs -> publications -> job_history):
// fails closed if shared capacity.integrity_blocked is TRUE, verifies PUBLISH_FAILED +
// FAILED + retryable + no ACK receipt + retained result/event + active slot ceiling,
// reacquires exactly one active slot (zero new reserved_bytes), increments publication
// generation, resets generation_attempt & deadline, preserves immutable event_id/bytes/topic/key/headers,
// and appends audited actor/reason history.
func (s *Store) RequeuePublication(ctx context.Context, req application.PublicationRequeueRequest) (application.JobSnapshot, error) {
	if err := req.JobID.Validate(); err != nil {
		return application.JobSnapshot{}, fmt.Errorf("job id: %w", application.ErrInvalidInput)
	}
	if err := req.Actor.Validate(); err != nil {
		return application.JobSnapshot{}, err
	}
	if req.NewDeadline < time.Second || req.MaxActiveJobs < 1 {
		return application.JobSnapshot{}, fmt.Errorf("invalid publication requeue bounds: %w", application.ErrInvalidConfig)
	}
	reason := sanitizeShortCode(req.Reason, "operator_publication_requeue", 256)

	var out application.JobSnapshot
	err := s.runInTx(ctx, func(ctx context.Context, tx pgx.Tx) error {
		out = application.JobSnapshot{}
		// Global Lock #1: capacity row FIRST; fail closed if shared integrity gate blocked!
		var capActive int64
		var integrityBlocked bool
		if err := tx.QueryRow(ctx, `
			SELECT active_jobs, integrity_blocked
			FROM eventworks.capacity
			WHERE id = 1
			FOR UPDATE`,
		).Scan(&capActive, &integrityBlocked); err != nil {
			return err
		}
		if integrityBlocked {
			return application.ErrCapacityDrift
		}

		// Global Lock #3: job row.
		var (
			issuer    string
			subject   string
			pipeStr   string
			revStr    string
			jobStatus string
			corrStr   string
			procAtt   int
			createdAt time.Time
		)
		err := tx.QueryRow(ctx, `
			SELECT principal_issuer, principal_subject, pipeline_id, pipeline_revision,
			       status, correlation_id, process_attempt_total, created_at
			FROM eventworks.jobs
			WHERE id = $1
			FOR UPDATE`,
			req.JobID.String(),
		).Scan(&issuer, &subject, &pipeStr, &revStr, &jobStatus, &corrStr, &procAtt, &createdAt)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return application.ErrNotFound
			}
			return err
		}

		// Global Lock #4: publication row (including immutable artifact fields for F05 verification).
		var (
			eventID    string
			topic      string
			partKey    []byte
			valBytes   []byte
			headersRaw []byte
			pubState   string
			pubAtt     int
			pubGen     int
			pubFence   int64
			retryable  *bool
			ackAt      *time.Time
		)
		err = tx.QueryRow(ctx, `
			SELECT event_id, topic, partition_key, value_bytes, headers,
			       state, attempt_total, generation, lease_fence, failure_retryable, ack_at
			FROM eventworks.publications
			WHERE job_id = $1
			FOR UPDATE`,
			req.JobID.String(),
		).Scan(&eventID, &topic, &partKey, &valBytes, &headersRaw, &pubState, &pubAtt, &pubGen, &pubFence, &retryable, &ackAt)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return application.ErrInvalidState
			}
			return err
		}
		if req.EventID != "" && eventID != req.EventID.String() {
			return application.ErrNotFound
		}

		if jobStatus != string(domain.JobStatePublishFailed) ||
			pubState != string(domain.PublicationStateFailed) ||
			retryable == nil || !*retryable ||
			ackAt != nil {
			return application.ErrInvalidState
		}
		if pubGen >= application.MaxRetryGeneration {
			return fmt.Errorf("publication generation ceiling reached: %w", application.ErrInvalidState)
		}
		if req.ExpectedGeneration > 0 && pubGen != req.ExpectedGeneration {
			return fmt.Errorf("expected publication generation %d does not match current generation %d: %w",
				req.ExpectedGeneration, pubGen, application.ErrStaleGeneration)
		}
		newGen := pubGen + 1

		// F05: Reject T9 requeue if the persisted publication artifact or envelope identity is malformed.
		evIDParsed, err := domain.ParseEventID(eventID)
		if err != nil {
			return fmt.Errorf("stored publication event_id invalid: %w", application.ErrInvalidState)
		}
		var headersMap map[string]string
		if len(headersRaw) > 0 {
			if err := json.Unmarshal(headersRaw, &headersMap); err != nil {
				return fmt.Errorf("stored publication headers invalid: %w", application.ErrInvalidState)
			}
		}
		if _, err := application.NewPublicationRecord(evIDParsed, req.JobID, topic, partKey, valBytes, headersMap); err != nil {
			return fmt.Errorf("stored publication artifact corrupt: %w", application.ErrInvalidState)
		}

		var hasResult bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM eventworks.results WHERE job_id = $1)`, req.JobID.String()).Scan(&hasResult); err != nil {
			return err
		}
		if !hasResult {
			return application.ErrInvalidState
		}

		newActive, err := checkedAddInt64(capActive, 1)
		if err != nil {
			return err
		}
		if newActive > req.MaxActiveJobs {
			return application.ErrCapacityExceeded
		}

		if _, err := tx.Exec(ctx, `
			UPDATE eventworks.publications
			   SET state = 'RETRYING',
			       generation = $4,
			       generation_attempt = 0,
			       deadline = clock_timestamp() + make_interval(secs => $2),
			       next_at = clock_timestamp(),
			       failure_code = NULL,
			       failure_retryable = NULL,
			       updated_at = clock_timestamp()
			 WHERE event_id = $1 AND job_id = $3`,
			eventID, req.NewDeadline.Seconds(), req.JobID.String(), newGen,
		); err != nil {
			return err
		}

		var updatedAt time.Time
		if err := tx.QueryRow(ctx, `
			UPDATE eventworks.jobs
			   SET status = 'PUBLISH_RETRYING',
			       failure_code = NULL,
			       failure_retryable = NULL,
			       updated_at = clock_timestamp()
			 WHERE id = $1
			 RETURNING updated_at`,
			req.JobID.String(),
		).Scan(&updatedAt); err != nil {
			return err
		}

		if _, err := tx.Exec(ctx, `
			UPDATE eventworks.capacity
			   SET active_jobs = $1,
			       updated_at = clock_timestamp()
			 WHERE id = 1`,
			newActive,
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
				job_id, event_id, transition, actor_issuer, actor_subject, reason, audit_id, generation, attempt, fence
			) VALUES ($1, $2, 'PUBLISH_RETRYING', $3, $4, $5, $6, $7, $8, $9)`,
			req.JobID.String(), eventID, req.Actor.Issuer(), req.Actor.Subject(), reason, auditIDVal, newGen, pubAtt, pubFence,
		); err != nil {
			return err
		}

		snap, _, err := buildJobSnapshotAndOwner(
			req.JobID.String(), issuer, subject, pipeStr, revStr,
			string(domain.JobStatePublishRetrying), corrStr,
			createdAt, updatedAt, procAtt, pubAtt, nil,
		)
		if err != nil {
			return err
		}
		snap.PublicationGeneration = newGen
		out = snap
		return nil
	})
	if err == nil && s.hooks != nil && s.hooks.AfterRequeuePublicationCommitAmbiguous != nil {
		if hookErr := s.hooks.AfterRequeuePublicationCommitAmbiguous(ctx); hookErr != nil {
			return application.JobSnapshot{}, fmt.Errorf("simulated T9 publication requeue commit ambiguity: %w", application.ErrAmbiguousCommit)
		}
	}
	if err != nil {
		return application.JobSnapshot{}, err
	}
	return out, nil
}
