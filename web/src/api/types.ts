// Exact transport DTOs aligned with api/openapi.yaml (v0.3.0) and
// internal/adapter/inbound/httpapi/{dto,operations}.go.

export const JOB_STATES = [
  'ACCEPTED',
  'PROCESSING',
  'PROCESS_RETRYING',
  'PROCESSING_FAILED',
  'PUBLISH_PENDING',
  'PUBLISH_RETRYING',
  'PUBLISH_FAILED',
  'COMPLETED',
] as const;

export type JobState = (typeof JOB_STATES)[number];

export const PUBLICATION_STATES = [
  'PENDING',
  'SENDING',
  'RETRYING',
  'FAILED',
  'ACKED',
] as const;

export type PublicationState = (typeof PUBLICATION_STATES)[number];

export type DependencyStatus = 'up' | 'down' | 'degraded' | 'disabled' | 'unknown';

export interface ErrorResponse {
  code: string;
  message: string;
  correlation_id: string;
}

export interface JobResponse {
  job_id: string;
  status: JobState;
  status_url: string;
  pipeline?: string;
  revision?: string;
  correlation_id?: string;
  created_at?: string;
  updated_at?: string;
  processing_attempts?: number;
  publication_attempts?: number;
  processing_generation?: number;
  publication_generation?: number;
  failure_code?: string | null;
}

export interface JobPageResponse {
  items: JobResponse[];
  next_cursor: string | null;
}

export interface LosslessPayloadResponse {
  job_id: string;
  pipeline: string;
  revision: string;
  status: JobState;
  processor_id?: string;
  processor_version?: string;
  schema_digest?: string;
  recorded_at: string;
  /** Exact raw JSON substring of the "data" field (preserves > 2^53-1 integers). */
  rawDataJson: string;
  /** Lossless pretty-printed representation of rawDataJson. */
  formattedDataJson: string;
}

export interface TimelineEntryResponse {
  seq_id: number;
  transition: string;
  event_id?: string | null;
  actor?: string;
  actor_redacted?: boolean;
  reason?: string;
  reason_redacted?: boolean;
  audit_id?: string;
  generation?: number | null;
  attempt?: number | null;
  fence?: number | null;
  at: string;
}

export interface TimelinePageResponse {
  items: TimelineEntryResponse[];
  next_cursor: string | null;
}

export interface PipelineResponse {
  name: string;
  revision: string;
  revision_digest: string;
  enabled: boolean;
  processor: string;
  version: string;
  input_schema_id: string;
  output_schema_id: string;
  event_type: string;
  event_schema_version: string;
  max_processing_attempts: number;
  max_publication_attempts: number;
  updated_at: string;
}

export interface PipelinePageResponse {
  items: PipelineResponse[];
  next_cursor: string | null;
}

export interface PublicationResponse {
  event_id: string;
  job_id: string;
  pipeline: string;
  status: PublicationState;
  topic: string;
  partition_key_present: boolean;
  attempts: number;
  generation: number;
  generation_attempt: number;
  max_attempts: number;
  ack_topic?: string | null;
  partition?: number | null;
  offset?: number | null;
  ack_at?: string | null;
  failure_code?: string | null;
  failure_retryable?: boolean | null;
  created_at: string;
  updated_at: string;
}

export interface PublicationPageResponse {
  items: PublicationResponse[];
  next_cursor: string | null;
}

export interface RetryRequest {
  reason: string;
  expected_generation: number;
}

export interface RetryResponse {
  job_id: string;
  event_id?: string | null;
  phase: 'PROCESSING' | 'PUBLICATION';
  accepted_transition: 'PROCESS_RETRYING' | 'PUBLISH_RETRYING';
  status: JobState;
  previous_generation: number;
  new_generation: number;
  audit_id: string;
  observed_at: string;
}

export interface OverviewCapacityResponse {
  active_jobs: number;
  max_active_jobs: number;
  actual_logical_bytes: number;
  reserved_logical_bytes: number;
  max_logical_bytes: number;
  integrity_blocked: boolean;
}

export interface OverviewResponse {
  observed_at: string;
  window_seconds: number;
  global_scope: boolean;
  scoped_pipelines?: string[];
  accepted: number;
  processed: number;
  completed: number;
  processing_failed: number;
  publication_failed: number;
  processing_retries: number;
  publication_retries: number;
  backlog_processing: number;
  backlog_publication: number;
  oldest_pending_processing_seconds: number | null;
  oldest_pending_publication_seconds: number | null;
  capacity?: OverviewCapacityResponse;
}

export interface DependencyObservationResponse {
  name: string;
  status: DependencyStatus;
  observed_at: string | null;
}

export interface SafeRuntimeLimitsResponse {
  worker_slots: number;
  relay_slots: number;
  max_active_jobs: number;
  max_logical_bytes: number;
  max_body_bytes: number;
  max_payload_bytes: number;
  default_page_limit: number;
  max_page_limit: number;
}

export interface RuntimeStatusResponse {
  observed_at: string;
  version: string;
  profile: string;
  business_enabled: boolean;
  ready: boolean;
  config_generation: number;
  integrity_blocked: boolean;
  active_workers: number;
  active_publishers: number;
  limits: SafeRuntimeLimitsResponse;
  dependencies: DependencyObservationResponse[];
}

export interface JobListParams {
  limit?: number;
  cursor?: string;
  status?: JobState;
  pipeline?: string;
  created_from?: string;
  created_to?: string;
}

export interface PublicationListParams {
  limit?: number;
  cursor?: string;
  state?: PublicationState;
  job_id?: string;
  pipeline?: string;
  created_from?: string;
  created_to?: string;
}

export interface PageParams {
  limit?: number;
  cursor?: string;
}
