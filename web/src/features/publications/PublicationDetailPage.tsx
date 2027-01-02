import { Link, useParams } from 'react-router';
import { usePublicationDetailQuery } from '../../api/queries';
import { FreshnessBar, StatusBadge, publicationStatusTone } from '../../ui';
import { RetryControl } from '../retry/RetryControl';
import { ApiErrorAlert } from '../shared/ApiErrorAlert';

export function PublicationDetailPage() {
  const { eventId = '' } = useParams();
  const query = usePublicationDetailQuery(eventId);
  const pub = query.data;
  const isActive = pub?.status === 'PENDING' || pub?.status === 'SENDING' || pub?.status === 'RETRYING';

  return (
    <section aria-labelledby="pub-detail-heading">
      <div className="ew-page-header">
        <div>
          <div className="ew-kv-label">
            <Link to="/publications">← Back to Publications</Link>
          </div>
          <h1 id="pub-detail-heading" className="ew-page-title ew-mono">
            {eventId}
          </h1>
        </div>
        <div className="ew-row-actions">
          {pub && (
            <RetryControl
              phase="PUBLICATION"
              targetId={pub.event_id}
              expectedGeneration={pub.generation}
              eligible={pub.status === 'FAILED'}
              onRefreshSnapshot={() => void query.refetch()}
            />
          )}
          <FreshnessBar
            fetchedAtMs={query.dataUpdatedAt}
            isFetching={query.isFetching}
            isStaleError={Boolean(pub && query.isError)}
            pollingLabel={isActive ? 'polls every 5s (active)' : 'polling paused'}
            onRefresh={() => void query.refetch()}
          />
        </div>
      </div>

      {query.isError && <ApiErrorAlert error={query.error} resourceLabel="publication" />}

      {query.isPending && !pub && (
        <div className="ew-card" role="status" aria-live="polite">
          Loading publication details…
        </div>
      )}

      {pub && (
        <>
          <div className="ew-card">
            <h2 className="ew-card-title">Publication Metadata</h2>
            <div className="ew-grid ew-grid-kv">
              <div>
                <div className="ew-kv-label">Status</div>
                <div className="ew-kv-value">
                  <StatusBadge label={pub.status} tone={publicationStatusTone(pub.status)} />
                </div>
              </div>
              <div>
                <div className="ew-kv-label">Owning Job</div>
                <div className="ew-kv-value">
                  <Link to={`/jobs/${encodeURIComponent(pub.job_id)}`} className="ew-mono">
                    {pub.job_id}
                  </Link>
                </div>
              </div>
              <div>
                <div className="ew-kv-label">Pipeline</div>
                <div className="ew-kv-value ew-mono">{pub.pipeline}</div>
              </div>
              <div>
                <div className="ew-kv-label">Approved Topic</div>
                <div className="ew-kv-value ew-mono">{pub.topic}</div>
              </div>
              <div>
                <div className="ew-kv-label">Partition Key Present</div>
                <div className="ew-kv-value">{pub.partition_key_present ? 'Yes (raw key omitted)' : 'No'}</div>
              </div>
              <div>
                <div className="ew-kv-label">Attempts / Generation</div>
                <div className="ew-kv-value">
                  {pub.attempts} total (gen {pub.generation}: {pub.generation_attempt}/{pub.max_attempts})
                </div>
              </div>
              <div>
                <div className="ew-kv-label">Failure Code</div>
                <div className="ew-kv-value ew-mono">
                  {pub.failure_code ?? 'None'}
                  {pub.failure_retryable !== null && pub.failure_retryable !== undefined
                    ? ` (retryable=${String(pub.failure_retryable)})`
                    : ''}
                </div>
              </div>
              <div>
                <div className="ew-kv-label">Created / Updated (UTC)</div>
                <div className="ew-kv-value ew-mono">
                  {pub.created_at} / {pub.updated_at}
                </div>
              </div>
            </div>
          </div>

          <div className="ew-card">
            <h2 className="ew-card-title">Kafka Broker Delivery Receipt</h2>
            {pub.ack_topic ? (
              <div className="ew-grid ew-grid-kv">
                <div>
                  <div className="ew-kv-label">ACK Topic</div>
                  <div className="ew-kv-value ew-mono">{pub.ack_topic}</div>
                </div>
                <div>
                  <div className="ew-kv-label">Partition</div>
                  <div className="ew-kv-value ew-mono">{pub.partition ?? '—'}</div>
                </div>
                <div>
                  <div className="ew-kv-label">Offset</div>
                  <div className="ew-kv-value ew-mono">{pub.offset ?? '—'}</div>
                </div>
                <div>
                  <div className="ew-kv-label">ACK Timestamp (UTC)</div>
                  <div className="ew-kv-value ew-mono">{pub.ack_at ?? '—'}</div>
                </div>
              </div>
            ) : (
              <p className="ew-kv-label" style={{ margin: 0 }}>
                No broker acknowledgement receipt recorded yet.
              </p>
            )}
          </div>
        </>
      )}
    </section>
  );
}
