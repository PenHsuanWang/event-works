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

var _ application.OperationsReadStore = (*Store)(nil)

// buildJobScopePredicate appends exact SQL-side authorization predicates matching
// application.QueryScope BEFORE LIMIT so unauthorized rows never enter pagination (Decision S/T).
func buildJobScopePredicate(scope application.QueryScope, alias string, args *[]any) (string, error) {
	if scope.AllowAllPrincipalsAllPipelines {
		return "TRUE", nil
	}
	var branches []string
	if len(scope.AllowedCrossPrincipalPipelines) > 0 {
		pipes := pipelineStrings(scope.AllowedCrossPrincipalPipelines)
		*args = append(*args, pipes)
		branches = append(branches, fmt.Sprintf("(%s.pipeline_id = ANY($%d::text[]))", alias, len(*args)))
	}
	if scope.AllowOwnAllPipelines {
		*args = append(*args, scope.Owner.Issuer(), scope.Owner.Subject())
		branches = append(branches, fmt.Sprintf("(%s.principal_issuer = $%d AND %s.principal_subject = $%d)",
			alias, len(*args)-1, alias, len(*args)))
	} else if len(scope.AllowedOwnPipelines) > 0 {
		pipes := pipelineStrings(scope.AllowedOwnPipelines)
		*args = append(*args, scope.Owner.Issuer(), scope.Owner.Subject(), pipes)
		branches = append(branches, fmt.Sprintf("(%s.principal_issuer = $%d AND %s.principal_subject = $%d AND %s.pipeline_id = ANY($%d::text[]))",
			alias, len(*args)-2, alias, len(*args)-1, alias, len(*args)))
	}
	if len(branches) == 0 {
		return "", application.ErrForbidden
	}
	return "(" + strings.Join(branches, " OR ") + ")", nil
}

func pipelineStrings(ids []domain.PipelineID) []string {
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = id.String()
	}
	return out
}

// ListJobsScoped executes an authorization-scoped keyset query ordered by (created_at DESC, id DESC)
// using LIMIT+1 lookahead without fetching BYTEA payload columns (Decision T).
func (s *Store) ListJobsScoped(
	ctx context.Context,
	scope application.QueryScope,
	filter application.JobListFilter,
	after *application.CursorKey,
) ([]application.JobSnapshot, bool, error) {
	opCtx, cancel := s.withOpTimeout(ctx)
	defer cancel()

	var (
		conds []string
		args  []any
	)
	scopeExpr, err := buildJobScopePredicate(scope, "j", &args)
	if err != nil {
		return nil, false, err
	}
	conds = append(conds, scopeExpr)

	if filter.Status != nil {
		args = append(args, filter.Status.String())
		conds = append(conds, fmt.Sprintf("j.status = $%d", len(args)))
	}
	if filter.Pipeline != nil {
		args = append(args, filter.Pipeline.String())
		conds = append(conds, fmt.Sprintf("j.pipeline_id = $%d", len(args)))
	}
	if filter.CreatedFrom != nil && filter.CreatedTo != nil {
		args = append(args, filter.CreatedFrom.UTC(), filter.CreatedTo.UTC())
		conds = append(conds, fmt.Sprintf("j.created_at >= $%d AND j.created_at <= $%d", len(args)-1, len(args)))
	}
	if after != nil {
		cursorTime := time.Unix(0, after.TimestampNano).UTC()
		args = append(args, cursorTime, after.ID)
		conds = append(conds, fmt.Sprintf("(j.created_at, j.id) < ($%d, $%d)", len(args)-1, len(args)))
	}
	args = append(args, filter.Limit+1)
	limitParam := len(args)

	query := fmt.Sprintf(`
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
		WHERE %s
		ORDER BY j.created_at DESC, j.id DESC
		LIMIT $%d`,
		strings.Join(conds, " AND "),
		limitParam,
	)

	rows, err := s.pool.Query(opCtx, query, args...)
	if err != nil {
		return nil, false, mapPgError(err)
	}
	defer rows.Close()

	out := make([]application.JobSnapshot, 0, filter.Limit)
	hasMore := false
	for rows.Next() {
		var (
			idStr, issuer, subject, pipeStr, revStr, statusStr, corrStr string
			createdAt, updatedAt                                        time.Time
			procAtt, pubAtt, procGen, pubGen                            int
			failCode                                                    *string
		)
		if err := rows.Scan(
			&idStr, &issuer, &subject, &pipeStr, &revStr, &statusStr, &corrStr,
			&createdAt, &updatedAt, &procAtt, &pubAtt, &procGen, &pubGen, &failCode,
		); err != nil {
			return nil, false, mapPgError(err)
		}
		if len(out) == filter.Limit {
			hasMore = true
			break
		}
		snap, _, err := buildJobSnapshotAndOwner(
			idStr, issuer, subject, pipeStr, revStr, statusStr, corrStr,
			createdAt, updatedAt, procAtt, pubAtt, failCode,
		)
		if err != nil {
			return nil, false, err
		}
		snap.ProcessingGeneration = procGen
		snap.PublicationGeneration = pubGen
		out = append(out, snap)
	}
	if err := rows.Err(); err != nil {
		return nil, false, mapPgError(err)
	}
	return out, hasMore, nil
}

// GetJobInputWithOwner loads exact retained input BYTEA, ownership, and authoritative
// input_purged_at tombstone without modifying byte representation or numeric fidelity.
func (s *Store) GetJobInputWithOwner(
	ctx context.Context,
	jobID domain.JobID,
) (application.JobPayloadRecord, application.ResourceOwnership, *time.Time, error) {
	opCtx, cancel := s.withOpTimeout(ctx)
	defer cancel()

	var (
		issuer, subject, pipeStr, revStr, statusStr string
		inputBytes                                  []byte
		createdAt                                   time.Time
		inputPurgedAt                               *time.Time
	)
	err := s.pool.QueryRow(opCtx, `
		SELECT
			j.principal_issuer,
			j.principal_subject,
			j.pipeline_id,
			j.pipeline_revision,
			j.status,
			j.input_bytes,
			j.created_at,
			j.input_purged_at
		FROM eventworks.jobs j
		WHERE j.id = $1`,
		jobID.String(),
	).Scan(&issuer, &subject, &pipeStr, &revStr, &statusStr, &inputBytes, &createdAt, &inputPurgedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return application.JobPayloadRecord{}, application.ResourceOwnership{}, nil, application.ErrNotFound
		}
		return application.JobPayloadRecord{}, application.ResourceOwnership{}, nil, mapPgError(err)
	}
	ownerKey, err := application.NewPrincipalKey(issuer, subject)
	if err != nil {
		return application.JobPayloadRecord{}, application.ResourceOwnership{}, nil, err
	}
	pipeID, err := domain.ParsePipelineID(pipeStr)
	if err != nil {
		return application.JobPayloadRecord{}, application.ResourceOwnership{}, nil, err
	}
	rev, err := domain.ParsePipelineRevision(revStr)
	if err != nil {
		return application.JobPayloadRecord{}, application.ResourceOwnership{}, nil, err
	}
	status, err := domain.ParseJobState(statusStr)
	if err != nil {
		return application.JobPayloadRecord{}, application.ResourceOwnership{}, nil, err
	}
	rec := application.JobPayloadRecord{
		JobID:      jobID,
		Pipeline:   pipeID,
		Revision:   rev,
		Status:     status,
		Data:       json.RawMessage(bytes.Clone(inputBytes)),
		RecordedAt: createdAt.UTC(),
	}
	ownership := application.ResourceOwnership{Owner: ownerKey, Pipeline: pipeID}
	return rec, ownership, inputPurgedAt, nil
}

// GetJobResultWithOwner loads job ownership, lifecycle state, authoritative result_purged_at
// tombstone, and exact retained result BYTEA (if present) without inferring purge from absence.
func (s *Store) GetJobResultWithOwner(
	ctx context.Context,
	jobID domain.JobID,
) (application.JobPayloadRecord, application.ResourceOwnership, domain.JobState, *time.Time, bool, error) {
	opCtx, cancel := s.withOpTimeout(ctx)
	defer cancel()

	var (
		issuer, subject, pipeStr, revStr, statusStr string
		resultPurgedAt                              *time.Time
		dataBytes                                   []byte
		schemaDigest, procIDStr, procVerStr         *string
		processedAt                                 *time.Time
	)
	err := s.pool.QueryRow(opCtx, `
		SELECT
			j.principal_issuer,
			j.principal_subject,
			j.pipeline_id,
			j.pipeline_revision,
			j.status,
			j.result_purged_at,
			r.data_bytes,
			r.output_schema_digest,
			r.processor_id,
			r.processor_version,
			r.processed_at
		FROM eventworks.jobs j
		LEFT JOIN eventworks.results r ON r.job_id = j.id
		WHERE j.id = $1`,
		jobID.String(),
	).Scan(
		&issuer, &subject, &pipeStr, &revStr, &statusStr,
		&resultPurgedAt,
		&dataBytes, &schemaDigest, &procIDStr, &procVerStr, &processedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return application.JobPayloadRecord{}, application.ResourceOwnership{}, "", nil, false, application.ErrNotFound
		}
		return application.JobPayloadRecord{}, application.ResourceOwnership{}, "", nil, false, mapPgError(err)
	}
	ownerKey, err := application.NewPrincipalKey(issuer, subject)
	if err != nil {
		return application.JobPayloadRecord{}, application.ResourceOwnership{}, "", nil, false, err
	}
	pipeID, err := domain.ParsePipelineID(pipeStr)
	if err != nil {
		return application.JobPayloadRecord{}, application.ResourceOwnership{}, "", nil, false, err
	}
	rev, err := domain.ParsePipelineRevision(revStr)
	if err != nil {
		return application.JobPayloadRecord{}, application.ResourceOwnership{}, "", nil, false, err
	}
	status, err := domain.ParseJobState(statusStr)
	if err != nil {
		return application.JobPayloadRecord{}, application.ResourceOwnership{}, "", nil, false, err
	}
	ownership := application.ResourceOwnership{Owner: ownerKey, Pipeline: pipeID}

	hasResult := processedAt != nil && procIDStr != nil && procVerStr != nil && schemaDigest != nil
	if !hasResult {
		return application.JobPayloadRecord{}, ownership, status, resultPurgedAt, false, nil
	}
	procID, err := domain.ParseProcessorID(*procIDStr)
	if err != nil {
		return application.JobPayloadRecord{}, ownership, status, resultPurgedAt, false, fmt.Errorf("stored processor_id: %w", application.ErrArtifactCorrupt)
	}
	procVer, err := domain.ParseProcessorVersion(*procVerStr)
	if err != nil {
		return application.JobPayloadRecord{}, ownership, status, resultPurgedAt, false, fmt.Errorf("stored processor_version: %w", application.ErrArtifactCorrupt)
	}
	rec := application.JobPayloadRecord{
		JobID:            jobID,
		Pipeline:         pipeID,
		Revision:         rev,
		Status:           status,
		Data:             json.RawMessage(bytes.Clone(dataBytes)),
		ProcessorID:      procID,
		ProcessorVersion: procVer,
		SchemaDigest:     *schemaDigest,
		RecordedAt:       processedAt.UTC(),
	}
	return rec, ownership, status, resultPurgedAt, true, nil
}

// ListJobTimeline reads authoritative append-only job_history entries ordered strictly by id ASC.
func (s *Store) ListJobTimeline(
	ctx context.Context,
	jobID domain.JobID,
	limit int,
	afterSeqID *int64,
) ([]application.TimelineEntry, bool, error) {
	opCtx, cancel := s.withOpTimeout(ctx)
	defer cancel()

	var (
		rows pgx.Rows
		err  error
	)
	if afterSeqID != nil {
		rows, err = s.pool.Query(opCtx, `
			SELECT id, job_id, event_id, transition, actor_issuer, actor_subject, reason, audit_id, generation, attempt, fence, at
			FROM eventworks.job_history
			WHERE job_id = $1 AND id > $2
			ORDER BY id ASC
			LIMIT $3`,
			jobID.String(), *afterSeqID, limit+1,
		)
	} else {
		rows, err = s.pool.Query(opCtx, `
			SELECT id, job_id, event_id, transition, actor_issuer, actor_subject, reason, audit_id, generation, attempt, fence, at
			FROM eventworks.job_history
			WHERE job_id = $1
			ORDER BY id ASC
			LIMIT $2`,
			jobID.String(), limit+1,
		)
	}
	if err != nil {
		return nil, false, mapPgError(err)
	}
	defer rows.Close()

	out := make([]application.TimelineEntry, 0, limit)
	hasMore := false
	for rows.Next() {
		var (
			seqID                                                  int64
			jIDStr, transition                                     string
			evIDStr, actorIssuer, actorSubject, reason, auditIDStr *string
			generation, attempt                                    *int
			fence                                                  *int64
			at                                                     time.Time
		)
		if err := rows.Scan(&seqID, &jIDStr, &evIDStr, &transition, &actorIssuer, &actorSubject, &reason, &auditIDStr, &generation, &attempt, &fence, &at); err != nil {
			return nil, false, mapPgError(err)
		}
		if len(out) == limit {
			hasMore = true
			break
		}
		entry := application.TimelineEntry{
			SeqID:      seqID,
			JobID:      jobID,
			Transition: transition,
			Generation: generation,
			Attempt:    attempt,
			Fence:      fence,
			At:         at.UTC(),
		}
		if evIDStr != nil && *evIDStr != "" {
			if ev, evErr := domain.ParseEventID(*evIDStr); evErr == nil {
				entry.EventID = &ev
			}
		}
		if actorIssuer != nil {
			entry.ActorIssuer = *actorIssuer
		}
		if actorSubject != nil {
			entry.ActorSubject = *actorSubject
		}
		if reason != nil {
			entry.Reason = *reason
		}
		if auditIDStr != nil {
			entry.AuditID = *auditIDStr
		}
		out = append(out, entry)
	}
	if err := rows.Err(); err != nil {
		return nil, false, mapPgError(err)
	}
	return out, hasMore, nil
}

// ListPipelinesScoped returns authorized active pipeline metadata ordered by pipeline_id ASC.
func (s *Store) ListPipelinesScoped(
	ctx context.Context,
	scope application.PipelineQueryScope,
	limit int,
	afterID *string,
) ([]application.PipelineListItem, bool, error) {
	opCtx, cancel := s.withOpTimeout(ctx)
	defer cancel()

	var (
		conds []string
		args  []any
	)
	if !scope.AllowAllPipelines {
		if len(scope.AllowedPipelines) == 0 {
			return nil, false, application.ErrForbidden
		}
		args = append(args, pipelineStrings(scope.AllowedPipelines))
		conds = append(conds, fmt.Sprintf("a.pipeline_id = ANY($%d::text[])", len(args)))
	} else {
		conds = append(conds, "TRUE")
	}
	if afterID != nil {
		args = append(args, *afterID)
		conds = append(conds, fmt.Sprintf("a.pipeline_id > $%d", len(args)))
	}
	args = append(args, limit+1)
	query := fmt.Sprintf(`
		SELECT
			a.pipeline_id,
			a.active_revision,
			r.digest,
			a.enabled,
			r.processor_id,
			r.processor_version,
			r.input_schema_id,
			r.output_schema_id,
			r.event_type,
			r.event_schema_version,
			r.max_processing_attempts,
			r.max_publication_attempts,
			a.updated_at
		FROM eventworks.pipeline_activations a
		JOIN eventworks.pipeline_revisions r
		  ON r.pipeline_id = a.pipeline_id AND r.revision = a.active_revision
		WHERE %s
		ORDER BY a.pipeline_id ASC
		LIMIT $%d`,
		strings.Join(conds, " AND "),
		len(args),
	)

	rows, err := s.pool.Query(opCtx, query, args...)
	if err != nil {
		return nil, false, mapPgError(err)
	}
	defer rows.Close()

	out := make([]application.PipelineListItem, 0, limit)
	hasMore := false
	for rows.Next() {
		var (
			pIDStr, revStr, digest, procIDStr, procVerStr string
			inSchema, outSchema, evtType, evtVer          string
			enabled                                       bool
			maxProcAtt, maxPubAtt                         int
			updatedAt                                     time.Time
		)
		if err := rows.Scan(
			&pIDStr, &revStr, &digest, &enabled, &procIDStr, &procVerStr,
			&inSchema, &outSchema, &evtType, &evtVer, &maxProcAtt, &maxPubAtt, &updatedAt,
		); err != nil {
			return nil, false, mapPgError(err)
		}
		if len(out) == limit {
			hasMore = true
			break
		}
		pID, err := domain.ParsePipelineID(pIDStr)
		if err != nil {
			return nil, false, err
		}
		rev, err := domain.ParsePipelineRevision(revStr)
		if err != nil {
			return nil, false, err
		}
		procID, err := domain.ParseProcessorID(procIDStr)
		if err != nil {
			return nil, false, err
		}
		procVer, err := domain.ParseProcessorVersion(procVerStr)
		if err != nil {
			return nil, false, err
		}
		out = append(out, application.PipelineListItem{
			PipelineID:             pID,
			ActiveRevision:         rev,
			RevisionDigest:         digest,
			Enabled:                enabled,
			ProcessorID:            procID,
			ProcessorVersion:       procVer,
			InputSchemaID:          inSchema,
			OutputSchemaID:         outSchema,
			EventType:              evtType,
			EventSchemaVersion:     evtVer,
			MaxProcessingAttempts:  maxProcAtt,
			MaxPublicationAttempts: maxPubAtt,
			UpdatedAt:              updatedAt.UTC(),
		})
	}
	if err := rows.Err(); err != nil {
		return nil, false, mapPgError(err)
	}
	return out, hasMore, nil
}

// ListPublicationsScoped executes an authorization-scoped publication keyset query
// ordered by (p.created_at DESC, p.event_id DESC) without reading value_bytes or raw partition_key.
func (s *Store) ListPublicationsScoped(
	ctx context.Context,
	scope application.QueryScope,
	filter application.PublicationListFilter,
	after *application.CursorKey,
) ([]application.PublicationView, bool, error) {
	opCtx, cancel := s.withOpTimeout(ctx)
	defer cancel()

	var (
		conds []string
		args  []any
	)
	scopeExpr, err := buildJobScopePredicate(scope, "j", &args)
	if err != nil {
		return nil, false, err
	}
	conds = append(conds, scopeExpr)

	if filter.State != nil {
		args = append(args, filter.State.String())
		conds = append(conds, fmt.Sprintf("p.state = $%d", len(args)))
	}
	if filter.JobID != nil {
		args = append(args, filter.JobID.String())
		conds = append(conds, fmt.Sprintf("p.job_id = $%d", len(args)))
	}
	if filter.Pipeline != nil {
		args = append(args, filter.Pipeline.String())
		conds = append(conds, fmt.Sprintf("j.pipeline_id = $%d", len(args)))
	}
	if filter.CreatedFrom != nil && filter.CreatedTo != nil {
		args = append(args, filter.CreatedFrom.UTC(), filter.CreatedTo.UTC())
		conds = append(conds, fmt.Sprintf("p.created_at >= $%d AND p.created_at <= $%d", len(args)-1, len(args)))
	}
	if after != nil {
		cursorTime := time.Unix(0, after.TimestampNano).UTC()
		args = append(args, cursorTime, after.ID)
		conds = append(conds, fmt.Sprintf("(p.created_at, p.event_id) < ($%d, $%d)", len(args)-1, len(args)))
	}
	args = append(args, filter.Limit+1)

	query := fmt.Sprintf(`
		SELECT
			p.event_id,
			p.job_id,
			j.pipeline_id,
			p.state,
			p.topic,
			(octet_length(p.partition_key) > 0),
			p.attempt_total,
			p.generation,
			p.generation_attempt,
			p.max_attempts,
			p.ack_topic,
			p.ack_partition,
			p.ack_offset,
			p.ack_at,
			p.failure_code,
			p.failure_retryable,
			p.created_at,
			p.updated_at
		FROM eventworks.publications p
		JOIN eventworks.jobs j ON j.id = p.job_id
		WHERE %s
		ORDER BY p.created_at DESC, p.event_id DESC
		LIMIT $%d`,
		strings.Join(conds, " AND "),
		len(args),
	)

	rows, err := s.pool.Query(opCtx, query, args...)
	if err != nil {
		return nil, false, mapPgError(err)
	}
	defer rows.Close()

	out := make([]application.PublicationView, 0, filter.Limit)
	hasMore := false
	for rows.Next() {
		view, err := scanPublicationView(rows)
		if err != nil {
			return nil, false, err
		}
		if len(out) == filter.Limit {
			hasMore = true
			break
		}
		out = append(out, view)
	}
	if err := rows.Err(); err != nil {
		return nil, false, mapPgError(err)
	}
	return out, hasMore, nil
}

// GetPublicationWithOwner resolves event_id to its actual owning job and returns
// safe publication receipt metadata without raw payload or raw partition key.
func (s *Store) GetPublicationWithOwner(
	ctx context.Context,
	eventID domain.EventID,
) (application.PublicationView, application.ResourceOwnership, error) {
	opCtx, cancel := s.withOpTimeout(ctx)
	defer cancel()

	var (
		evIDStr, jobIDStr, pipeStr, stateStr, topic string
		issuer, subject                             string
		hasKey                                      bool
		attTotal, gen, genAtt, maxAtt               int
		ackTopic, failCode                          *string
		ackPart                                     *int32
		ackOffset                                   *int64
		ackAt                                       *time.Time
		failRetryable                               *bool
		createdAt, updatedAt                        time.Time
	)
	err := s.pool.QueryRow(opCtx, `
		SELECT
			p.event_id,
			p.job_id,
			j.pipeline_id,
			p.state,
			p.topic,
			(octet_length(p.partition_key) > 0),
			p.attempt_total,
			p.generation,
			p.generation_attempt,
			p.max_attempts,
			p.ack_topic,
			p.ack_partition,
			p.ack_offset,
			p.ack_at,
			p.failure_code,
			p.failure_retryable,
			p.created_at,
			p.updated_at,
			j.principal_issuer,
			j.principal_subject
		FROM eventworks.publications p
		JOIN eventworks.jobs j ON j.id = p.job_id
		WHERE p.event_id = $1`,
		eventID.String(),
	).Scan(
		&evIDStr, &jobIDStr, &pipeStr, &stateStr, &topic, &hasKey,
		&attTotal, &gen, &genAtt, &maxAtt,
		&ackTopic, &ackPart, &ackOffset, &ackAt,
		&failCode, &failRetryable, &createdAt, &updatedAt,
		&issuer, &subject,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return application.PublicationView{}, application.ResourceOwnership{}, application.ErrNotFound
		}
		return application.PublicationView{}, application.ResourceOwnership{}, mapPgError(err)
	}
	view, err := buildPublicationView(
		evIDStr, jobIDStr, pipeStr, stateStr, topic, hasKey,
		attTotal, gen, genAtt, maxAtt,
		ackTopic, ackPart, ackOffset, ackAt, failCode, failRetryable,
		createdAt, updatedAt,
	)
	if err != nil {
		return application.PublicationView{}, application.ResourceOwnership{}, err
	}
	ownerKey, err := application.NewPrincipalKey(issuer, subject)
	if err != nil {
		return application.PublicationView{}, application.ResourceOwnership{}, err
	}
	return view, application.ResourceOwnership{Owner: ownerKey, Pipeline: view.Pipeline}, nil
}

func scanPublicationView(rows pgx.Rows) (application.PublicationView, error) {
	var (
		evIDStr, jobIDStr, pipeStr, stateStr, topic string
		hasKey                                      bool
		attTotal, gen, genAtt, maxAtt               int
		ackTopic, failCode                          *string
		ackPart                                     *int32
		ackOffset                                   *int64
		ackAt                                       *time.Time
		failRetryable                               *bool
		createdAt, updatedAt                        time.Time
	)
	if err := rows.Scan(
		&evIDStr, &jobIDStr, &pipeStr, &stateStr, &topic, &hasKey,
		&attTotal, &gen, &genAtt, &maxAtt,
		&ackTopic, &ackPart, &ackOffset, &ackAt,
		&failCode, &failRetryable, &createdAt, &updatedAt,
	); err != nil {
		return application.PublicationView{}, mapPgError(err)
	}
	return buildPublicationView(
		evIDStr, jobIDStr, pipeStr, stateStr, topic, hasKey,
		attTotal, gen, genAtt, maxAtt,
		ackTopic, ackPart, ackOffset, ackAt, failCode, failRetryable,
		createdAt, updatedAt,
	)
}

func buildPublicationView(
	evIDStr, jobIDStr, pipeStr, stateStr, topic string,
	hasKey bool,
	attTotal, gen, genAtt, maxAtt int,
	ackTopic *string,
	ackPart *int32,
	ackOffset *int64,
	ackAt *time.Time,
	failCode *string,
	failRetryable *bool,
	createdAt, updatedAt time.Time,
) (application.PublicationView, error) {
	evID, err := domain.ParseEventID(evIDStr)
	if err != nil {
		return application.PublicationView{}, err
	}
	jobID, err := domain.ParseJobID(jobIDStr)
	if err != nil {
		return application.PublicationView{}, err
	}
	pipeID, err := domain.ParsePipelineID(pipeStr)
	if err != nil {
		return application.PublicationView{}, err
	}
	st, err := domain.ParsePublicationState(stateStr)
	if err != nil {
		return application.PublicationView{}, err
	}
	var ackAtUTC *time.Time
	if ackAt != nil {
		t := ackAt.UTC()
		ackAtUTC = &t
	}
	return application.PublicationView{
		EventID:             evID,
		JobID:               jobID,
		Pipeline:            pipeID,
		State:               st,
		Topic:               topic,
		PartitionKeyPresent: hasKey,
		AttemptTotal:        attTotal,
		Generation:          gen,
		GenerationAttempt:   genAtt,
		MaxAttempts:         maxAtt,
		AckTopic:            ackTopic,
		AckPartition:        ackPart,
		AckOffset:           ackOffset,
		AckAt:               ackAtUTC,
		FailureCode:         failCode,
		FailureRetryable:    failRetryable,
		CreatedAt:           createdAt.UTC(),
		UpdatedAt:           updatedAt.UTC(),
	}, nil
}

// GetOverviewSnapshot executes an internally consistent READ ONLY REPEATABLE READ
// transaction snapshot scoped by OverviewScope BEFORE aggregation (Decision W).
// Global singleton capacity totals are included ONLY when scope.AllPipelines is true.
func (s *Store) GetOverviewSnapshot(
	ctx context.Context,
	scope application.OverviewScope,
	window time.Duration,
) (application.OverviewSnapshot, error) {
	if !scope.AllPipelines && len(scope.AllowedPipelines) == 0 {
		return application.OverviewSnapshot{}, application.ErrForbidden
	}
	opCtx, cancel := s.withOpTimeout(ctx)
	defer cancel()

	tx, err := s.pool.BeginTx(opCtx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return application.OverviewSnapshot{}, mapPgError(err)
	}
	defer func() { _ = tx.Rollback(opCtx) }()

	var dbNow time.Time
	if err := tx.QueryRow(opCtx, `SELECT clock_timestamp()`).Scan(&dbNow); err != nil {
		return application.OverviewSnapshot{}, mapPgError(err)
	}
	since := dbNow.Add(-window)

	out := application.OverviewSnapshot{
		ObservedAt:      dbNow.UTC(),
		WindowSeconds:   int64(window / time.Second),
		GlobalScope:     scope.AllPipelines,
		ScopedPipelines: scope.AllowedPipelines,
	}

	var pipeArg []string
	if !scope.AllPipelines {
		pipeArg = pipelineStrings(scope.AllowedPipelines)
	}

	// 1A. Bounded time-window accepted jobs count using idx_jobs_created_id_desc /
	//     idx_jobs_pipeline_created_id_desc (WHERE j.created_at >= $1; never full-scans history).
	if scope.AllPipelines {
		err = tx.QueryRow(opCtx, `
			SELECT COUNT(*)
			FROM eventworks.jobs j
			WHERE j.created_at >= $1`,
			since,
		).Scan(&out.AcceptedJobsInWindow)
	} else {
		err = tx.QueryRow(opCtx, `
			SELECT COUNT(*)
			FROM eventworks.jobs j
			WHERE j.pipeline_id = ANY($1::text[])
			  AND j.created_at >= $2`,
			pipeArg, since,
		).Scan(&out.AcceptedJobsInWindow)
	}
	if err != nil {
		return application.OverviewSnapshot{}, mapPgError(err)
	}

	// 1B. Active processing backlog & true oldest pending processing age (from job created_at)
	//     using partial index idx_jobs_active_processing_backlog (excludes terminal history).
	var (
		oldestProcAge *float64
		oldestPubAge  *float64
	)
	if scope.AllPipelines {
		err = tx.QueryRow(opCtx, `
			SELECT
				COUNT(*),
				EXTRACT(EPOCH FROM ($1 - MIN(j.created_at)))::double precision
			FROM eventworks.jobs j
			WHERE j.status IN ('ACCEPTED', 'PROCESSING', 'PROCESS_RETRYING')`,
			dbNow,
		).Scan(&out.BacklogProcessing, &oldestProcAge)
	} else {
		err = tx.QueryRow(opCtx, `
			SELECT
				COUNT(*),
				EXTRACT(EPOCH FROM ($1 - MIN(j.created_at)))::double precision
			FROM eventworks.jobs j
			WHERE j.status IN ('ACCEPTED', 'PROCESSING', 'PROCESS_RETRYING')
			  AND j.pipeline_id = ANY($2::text[])`,
			dbNow, pipeArg,
		).Scan(&out.BacklogProcessing, &oldestProcAge)
	}
	if err != nil {
		return application.OverviewSnapshot{}, mapPgError(err)
	}

	// 1C. Active publication backlog & true oldest pending publication age (from immutable
	//     publications.created_at recorded at T4 outbox creation, never reset by retries)
	//     using partial index idx_publications_active_backlog.
	if scope.AllPipelines {
		err = tx.QueryRow(opCtx, `
			SELECT
				COUNT(*),
				EXTRACT(EPOCH FROM ($1 - MIN(p.created_at)))::double precision
			FROM eventworks.publications p
			WHERE p.state IN ('PENDING', 'RETRYING', 'SENDING')`,
			dbNow,
		).Scan(&out.BacklogPublication, &oldestPubAge)
	} else {
		err = tx.QueryRow(opCtx, `
			SELECT
				COUNT(*),
				EXTRACT(EPOCH FROM ($1 - MIN(p.created_at)))::double precision
			FROM eventworks.publications p
			JOIN eventworks.jobs j ON j.id = p.job_id
			WHERE p.state IN ('PENDING', 'RETRYING', 'SENDING')
			  AND j.pipeline_id = ANY($2::text[])`,
			dbNow, pipeArg,
		).Scan(&out.BacklogPublication, &oldestPubAge)
	}
	if err != nil {
		return application.OverviewSnapshot{}, mapPgError(err)
	}
	clampNonNegAge(&oldestProcAge)
	clampNonNegAge(&oldestPubAge)
	out.OldestPendingProcessingSeconds = oldestProcAge
	out.OldestPendingPublicationSeconds = oldestPubAge

	// 2. Bounded window transition/outcome counts using idx_job_history_at_transition (at >= $1).
	//    Distinct job counts for PROCESSED/COMPLETED/FAILED avoid double-counting retries;
	//    retry transitions explicitly count retry events separately (Decision W).
	if scope.AllPipelines {
		err = tx.QueryRow(opCtx, `
			SELECT
				COUNT(DISTINCT h.job_id) FILTER (WHERE h.transition = 'PROCESSED'),
				COUNT(DISTINCT h.job_id) FILTER (WHERE h.transition = 'COMPLETED'),
				COUNT(DISTINCT h.job_id) FILTER (WHERE h.transition = 'PROCESSING_FAILED'),
				COUNT(DISTINCT h.job_id) FILTER (WHERE h.transition = 'PUBLISH_FAILED'),
				COUNT(*) FILTER (WHERE h.transition = 'PROCESS_RETRYING'),
				COUNT(*) FILTER (WHERE h.transition = 'PUBLISH_RETRYING')
			FROM eventworks.job_history h
			WHERE h.at >= $1`,
			since,
		).Scan(
			&out.ProcessedJobsInWindow,
			&out.CompletedJobsInWindow,
			&out.ProcessingFailedJobsInWindow,
			&out.PublicationFailedJobsInWindow,
			&out.ProcessingRetryTransitions,
			&out.PublicationRetryTransitions,
		)
	} else {
		err = tx.QueryRow(opCtx, `
			SELECT
				COUNT(DISTINCT h.job_id) FILTER (WHERE h.transition = 'PROCESSED'),
				COUNT(DISTINCT h.job_id) FILTER (WHERE h.transition = 'COMPLETED'),
				COUNT(DISTINCT h.job_id) FILTER (WHERE h.transition = 'PROCESSING_FAILED'),
				COUNT(DISTINCT h.job_id) FILTER (WHERE h.transition = 'PUBLISH_FAILED'),
				COUNT(*) FILTER (WHERE h.transition = 'PROCESS_RETRYING'),
				COUNT(*) FILTER (WHERE h.transition = 'PUBLISH_RETRYING')
			FROM eventworks.job_history h
			JOIN eventworks.jobs j ON j.id = h.job_id
			WHERE h.at >= $1
			  AND j.pipeline_id = ANY($2::text[])`,
			since, pipeArg,
		).Scan(
			&out.ProcessedJobsInWindow,
			&out.CompletedJobsInWindow,
			&out.ProcessingFailedJobsInWindow,
			&out.PublicationFailedJobsInWindow,
			&out.ProcessingRetryTransitions,
			&out.PublicationRetryTransitions,
		)
	}
	if err != nil {
		return application.OverviewSnapshot{}, mapPgError(err)
	}

	// 3. Global singleton capacity totals are exposed ONLY to global overview operators (Decision S/W).
	if scope.AllPipelines {
		var capSnap application.OverviewCapacity
		if err := tx.QueryRow(opCtx, `
			SELECT active_jobs, actual_logical_bytes, reserved_logical_bytes, integrity_blocked
			FROM eventworks.capacity
			WHERE id = 1`,
		).Scan(&capSnap.ActiveJobs, &capSnap.ActualLogicalBytes, &capSnap.ReservedLogicalBytes, &capSnap.IntegrityBlocked); err != nil {
			return application.OverviewSnapshot{}, mapPgError(err)
		}
		out.Capacity = &capSnap
	}

	return out, nil
}

// GetBacklogSnapshot returns a bounded DB-derived backlog & oldest-pending age snapshot
// inside a single READ ONLY REPEATABLE READ transaction using narrow partial active-state
// indexes (idx_jobs_active_processing_backlog & idx_publications_active_backlog) so
// periodic metrics probes never full-scan accumulated historical terminal rows (F01).
// Oldest processing age is measured from jobs.created_at; oldest publication age is
// measured from immutable publications.created_at (T4 outbox creation), never updated_at.
func (s *Store) GetBacklogSnapshot(ctx context.Context) (application.BacklogSnapshot, error) {
	opCtx, cancel := s.withOpTimeout(ctx)
	defer cancel()

	tx, err := s.pool.BeginTx(opCtx, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return application.BacklogSnapshot{}, mapPgError(err)
	}
	defer func() { _ = tx.Rollback(opCtx) }()

	var (
		dbNow         time.Time
		procBacklog   int64
		pubBacklog    int64
		oldestProcAge *float64
		oldestPubAge  *float64
	)
	if err := tx.QueryRow(opCtx, `SELECT clock_timestamp()`).Scan(&dbNow); err != nil {
		return application.BacklogSnapshot{}, mapPgError(err)
	}
	if err := tx.QueryRow(opCtx, `
		SELECT
			COUNT(*),
			EXTRACT(EPOCH FROM ($1 - MIN(created_at)))::double precision
		FROM eventworks.jobs
		WHERE status IN ('ACCEPTED', 'PROCESSING', 'PROCESS_RETRYING')`,
		dbNow,
	).Scan(&procBacklog, &oldestProcAge); err != nil {
		return application.BacklogSnapshot{}, mapPgError(err)
	}
	if err := tx.QueryRow(opCtx, `
		SELECT
			COUNT(*),
			EXTRACT(EPOCH FROM ($1 - MIN(created_at)))::double precision
		FROM eventworks.publications
		WHERE state IN ('PENDING', 'RETRYING', 'SENDING')`,
		dbNow,
	).Scan(&pubBacklog, &oldestPubAge); err != nil {
		return application.BacklogSnapshot{}, mapPgError(err)
	}
	clampNonNegAge(&oldestProcAge)
	clampNonNegAge(&oldestPubAge)
	snap := application.BacklogSnapshot{
		ObservedAt:         dbNow.UTC(),
		ProcessingBacklog:  procBacklog,
		PublicationBacklog: pubBacklog,
	}
	if oldestProcAge != nil {
		snap.OldestPendingProcessingSeconds = *oldestProcAge
	}
	if oldestPubAge != nil {
		snap.OldestPendingPublicationSeconds = *oldestPubAge
	}
	return snap, nil
}

// ReconcileRetryAudit verifies whether an ambiguous T9 retry commit durably persisted
// the exact intended retry operation (matching audit_id, job_id, optional event_id,
// transition/phase, actor, and new generation). An ordinary read failing to find the
// audit record does NOT prove rollback; callers surface ErrAmbiguousCommit (503) (Decision U).
func (s *Store) ReconcileRetryAudit(
	ctx context.Context,
	auditID application.AuditID,
	expectedJobID domain.JobID,
	expectedEventID *domain.EventID,
	expectedPhase application.RetryPhase,
	expectedActor application.PrincipalKey,
	expectedNewGen int,
) (application.RetryAuditReconciliation, error) {
	opCtx, cancel := s.withOpTimeout(ctx)
	defer cancel()

	wantTransition := "PROCESS_RETRYING"
	if expectedPhase == application.RetryPhasePublication {
		wantTransition = "PUBLISH_RETRYING"
	}

	var (
		jobIDStr     string
		evIDStr      *string
		transition   string
		actorIssuer  *string
		actorSubject *string
		gen          *int
		at           time.Time
		jobStatusStr string
	)
	err := s.pool.QueryRow(opCtx, `
		SELECT h.job_id, h.event_id, h.transition, h.actor_issuer, h.actor_subject, h.generation, h.at, j.status
		FROM eventworks.job_history h
		JOIN eventworks.jobs j ON j.id = h.job_id
		WHERE h.audit_id = $1`,
		auditID.String(),
	).Scan(&jobIDStr, &evIDStr, &transition, &actorIssuer, &actorSubject, &gen, &at, &jobStatusStr)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return application.RetryAuditReconciliation{Confirmed: false}, nil
		}
		return application.RetryAuditReconciliation{}, mapPgError(err)
	}

	if jobIDStr != expectedJobID.String() ||
		transition != wantTransition ||
		actorIssuer == nil || *actorIssuer != expectedActor.Issuer() ||
		actorSubject == nil || *actorSubject != expectedActor.Subject() ||
		gen == nil || *gen != expectedNewGen {
		return application.RetryAuditReconciliation{Confirmed: false}, nil
	}
	if expectedEventID != nil {
		if evIDStr == nil || *evIDStr != expectedEventID.String() {
			return application.RetryAuditReconciliation{Confirmed: false}, nil
		}
	} else if evIDStr != nil {
		return application.RetryAuditReconciliation{Confirmed: false}, nil
	}
	curStatus, err := domain.ParseJobState(jobStatusStr)
	if err != nil {
		return application.RetryAuditReconciliation{}, err
	}
	return application.RetryAuditReconciliation{
		Confirmed: true,
		Outcome: application.RetryOutcome{
			JobID:              expectedJobID,
			EventID:            expectedEventID,
			Phase:              expectedPhase,
			AcceptedTransition: transition,
			Status:             curStatus,
			PreviousGeneration: expectedNewGen - 1,
			NewGeneration:      expectedNewGen,
			AuditID:            auditID,
			ObservedAt:         at.UTC(),
		},
	}, nil
}

func clampNonNegAge(p **float64) {
	if p == nil || *p == nil {
		return
	}
	if **p < 0 {
		z := 0.0
		*p = &z
	}
}
