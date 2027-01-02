import type { ReactNode } from 'react';
import { Link, useParams } from 'react-router';
import { isActiveJobState, useJobDetailQuery, usePublicationsListQuery } from '../../api/queries';
import type { JobResponse, PublicationResponse } from '../../api/types';
import {
  DataTable,
  FreshnessBar,
  StatusBadge,
  jobStatusTone,
  publicationStatusTone,
  type DataTableColumn,
} from '../../ui';
import { ApiErrorAlert } from '../shared/ApiErrorAlert';
import { JobTimelinePanel } from './JobTimelinePanel';
import { PayloadInspectorPanel } from './PayloadInspectorPanel';

const LINKED_PUB_COLUMNS: ReadonlyArray<DataTableColumn<PublicationResponse>> = [
  {
    key: 'event_id',
    header: 'Event ID',
    render: (p) => (
      <Link to={`/publications/${encodeURIComponent(p.event_id)}`} className="ew-mono">
        {p.event_id}
      </Link>
    ),
  },
  {
    key: 'status',
    header: 'Status',
    render: (p) => <StatusBadge label={p.status} tone={publicationStatusTone(p.status)} />,
  },
  {
    key: 'topic',
    header: 'Topic',
    render: (p) => <span className="ew-mono">{p.topic}</span>,
  },
  {
    key: 'receipt',
    header: 'Broker Receipt',
    render: (p) =>
      p.ack_topic ? (
        <span className="ew-mono">
          {p.ack_topic}[{p.partition ?? '—'}]@{p.offset ?? '—'}
        </span>
      ) : (
        '—'
      ),
  },
  {
    key: 'attempts',
    header: 'Attempts / Gen',
    render: (p) => (
      <span>
        {p.attempts} (gen {p.generation})
      </span>
    ),
  },
];

export interface JobDetailPageProps {
  renderRetryControl?: (job: JobResponse) => ReactNode;
}

export function JobDetailPage({ renderRetryControl }: JobDetailPageProps) {
  const { jobId = '' } = useParams();
  const jobQuery = useJobDetailQuery(jobId);
  const job = jobQuery.data;
  const pollActive = isActiveJobState(job?.status);

  const pubsQuery = usePublicationsListQuery({ job_id: jobId, limit: 20 });

  return (
    <section aria-labelledby="job-detail-heading">
      <div className="ew-page-header">
        <div>
          <div className="ew-kv-label">
            <Link to="/jobs">← Back to Jobs</Link>
          </div>
          <h1 id="job-detail-heading" className="ew-page-title ew-mono">
            {jobId}
          </h1>
        </div>
        <div className="ew-row-actions">
          {job && renderRetryControl ? renderRetryControl(job) : null}
          <FreshnessBar
            fetchedAtMs={jobQuery.dataUpdatedAt}
            isFetching={jobQuery.isFetching}
            isStaleError={Boolean(job && jobQuery.isError)}
            pollingLabel={pollActive ? 'polls every 5s (active)' : 'polling paused (terminal/failed)'}
            onRefresh={() => {
              void jobQuery.refetch();
              void pubsQuery.refetch();
            }}
          />
        </div>
      </div>

      {jobQuery.isError && <ApiErrorAlert error={jobQuery.error} resourceLabel="job" />}

      {jobQuery.isPending && !job && (
        <div className="ew-card" role="status" aria-live="polite">
          Loading job details…
        </div>
      )}

      {job && (
        <>
          <div className="ew-card">
            <h2 className="ew-card-title">Authoritative Job Metadata</h2>
            <div className="ew-grid ew-grid-kv">
              <div>
                <div className="ew-kv-label">Status</div>
                <div className="ew-kv-value">
                  <StatusBadge label={job.status} tone={jobStatusTone(job.status)} />
                </div>
              </div>
              <div>
                <div className="ew-kv-label">Pipeline & Pinned Revision</div>
                <div className="ew-kv-value ew-mono">
                  {job.pipeline ?? '—'} (rev {job.revision ?? '—'})
                </div>
              </div>
              <div>
                <div className="ew-kv-label">Correlation ID</div>
                <div className="ew-kv-value ew-mono">{job.correlation_id ?? '—'}</div>
              </div>
              <div>
                <div className="ew-kv-label">Processing (attempts / gen)</div>
                <div className="ew-kv-value">
                  {job.processing_attempts ?? 0} / gen {job.processing_generation ?? 1}
                </div>
              </div>
              <div>
                <div className="ew-kv-label">Publication (attempts / gen)</div>
                <div className="ew-kv-value">
                  {job.publication_attempts ?? 0} / gen {job.publication_generation ?? 1}
                </div>
              </div>
              <div>
                <div className="ew-kv-label">Failure Code</div>
                <div className="ew-kv-value ew-mono">{job.failure_code ?? 'None'}</div>
              </div>
              <div>
                <div className="ew-kv-label">Created (UTC)</div>
                <div className="ew-kv-value ew-mono">{job.created_at ?? '—'}</div>
              </div>
              <div>
                <div className="ew-kv-label">Updated (UTC)</div>
                <div className="ew-kv-value ew-mono">{job.updated_at ?? '—'}</div>
              </div>
            </div>
          </div>

          <div className="ew-card">
            <h2 className="ew-card-title">Linked Publications</h2>
            {pubsQuery.isError && <ApiErrorAlert error={pubsQuery.error} resourceLabel="publications" />}
            <DataTable
              caption="Linked publications"
              columns={LINKED_PUB_COLUMNS}
              rows={pubsQuery.data?.items ?? []}
              rowKey={(p) => p.event_id}
              loading={pubsQuery.isPending}
              emptyMessage="No publication records created for this job yet."
            />
          </div>

          <PayloadInspectorPanel key={job.job_id} jobId={job.job_id} />
          <JobTimelinePanel jobId={job.job_id} pollActive={pollActive} />
        </>
      )}
    </section>
  );
}
