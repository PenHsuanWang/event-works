import { useState } from 'react';
import { useOverviewQuery } from '../../api/queries';
import { ErrorBanner, FreshnessBar, StatusBadge } from '../../ui';
import { ApiErrorAlert } from '../shared/ApiErrorAlert';

const WINDOW_OPTIONS = ['15m', '1h', '6h', '24h'] as const;

function formatAgeSeconds(secs: number | null): string {
  if (secs === null) {
    return 'None active';
  }
  if (secs < 60) {
    return `${secs.toFixed(1)}s`;
  }
  return `${(secs / 60).toFixed(1)}m`;
}

function formatBytes(bytes: number): string {
  if (bytes < 1024) {
    return `${bytes} B`;
  }
  if (bytes < 1024 * 1024) {
    return `${(bytes / 1024).toFixed(1)} KiB`;
  }
  return `${(bytes / (1024 * 1024)).toFixed(2)} MiB`;
}

export function OverviewPage() {
  const [windowDuration, setWindowDuration] = useState<string>('1h');
  const query = useOverviewQuery(windowDuration);
  const data = query.data;

  return (
    <section aria-labelledby="overview-heading">
      <div className="ew-page-header">
        <div>
          <h1 id="overview-heading" className="ew-page-title">
            Operations Overview
          </h1>
          <p className="ew-page-subtitle">
            Consistent single-snapshot operational summary from PostgreSQL.
          </p>
        </div>
        <div className="ew-row-actions">
          <div className="ew-field">
            <label htmlFor="overview-window">Window</label>
            <select
              id="overview-window"
              className="ew-select"
              value={windowDuration}
              onChange={(e) => setWindowDuration(e.target.value)}
            >
              {WINDOW_OPTIONS.map((w) => (
                <option key={w} value={w}>
                  Last {w}
                </option>
              ))}
            </select>
          </div>
          <FreshnessBar
            observedAt={data?.observed_at}
            fetchedAtMs={query.dataUpdatedAt}
            isFetching={query.isFetching}
            isStaleError={Boolean(data && query.isError)}
            pollingLabel="polls every 15s"
            onRefresh={() => void query.refetch()}
          />
        </div>
      </div>

      {query.isError && <ApiErrorAlert error={query.error} resourceLabel="overview" />}

      {query.isPending && !data && (
        <div className="ew-card" role="status" aria-live="polite">
          Loading overview snapshot…
        </div>
      )}

      {data && (
        <>
          <div className="ew-card" style={{ display: 'flex', flexWrap: 'wrap', gap: '12px', alignItems: 'center' }}>
            <StatusBadge
              label={data.global_scope ? 'GLOBAL SCOPE' : 'PIPELINE SCOPED'}
              tone={data.global_scope ? 'info' : 'neutral'}
            />
            {!data.global_scope && data.scoped_pipelines && data.scoped_pipelines.length > 0 && (
              <span className="ew-kv-label">
                Pipelines: <span className="ew-mono">{data.scoped_pipelines.join(', ')}</span>
              </span>
            )}
            <span className="ew-kv-label">Window: {data.window_seconds}s</span>
          </div>

          {data.capacity?.integrity_blocked && (
            <ErrorBanner
              title="Capacity integrity gate is BLOCKED"
              message="New job admissions and retries are paused until authorized capacity reconciliation completes."
              code="CAPACITY_INTEGRITY_BLOCKED"
              tone="danger"
            />
          )}

          <div className="ew-grid ew-grid-metrics" style={{ marginBottom: '16px' }}>
            <div className="ew-metric-tile">
              <div className="ew-metric-label">Accepted</div>
              <div className="ew-metric-value">{data.accepted}</div>
            </div>
            <div className="ew-metric-tile">
              <div className="ew-metric-label">Processed</div>
              <div className="ew-metric-value">{data.processed}</div>
            </div>
            <div className="ew-metric-tile">
              <div className="ew-metric-label">Completed (ACKed)</div>
              <div className="ew-metric-value">{data.completed}</div>
            </div>
            <div className="ew-metric-tile">
              <div className="ew-metric-label">Processing Failed</div>
              <div className="ew-metric-value">{data.processing_failed}</div>
            </div>
            <div className="ew-metric-tile">
              <div className="ew-metric-label">Publication Failed</div>
              <div className="ew-metric-value">{data.publication_failed}</div>
            </div>
            <div className="ew-metric-tile">
              <div className="ew-metric-label">Processing Retries</div>
              <div className="ew-metric-value">{data.processing_retries}</div>
            </div>
            <div className="ew-metric-tile">
              <div className="ew-metric-label">Publication Retries</div>
              <div className="ew-metric-value">{data.publication_retries}</div>
            </div>
          </div>

          <div className="ew-card">
            <h2 className="ew-card-title">Active Backlog</h2>
            <div className="ew-grid ew-grid-kv">
              <div>
                <div className="ew-kv-label">Processing backlog</div>
                <div className="ew-kv-value">{data.backlog_processing}</div>
              </div>
              <div>
                <div className="ew-kv-label">Oldest pending processing</div>
                <div className="ew-kv-value">{formatAgeSeconds(data.oldest_pending_processing_seconds)}</div>
              </div>
              <div>
                <div className="ew-kv-label">Publication backlog</div>
                <div className="ew-kv-value">{data.backlog_publication}</div>
              </div>
              <div>
                <div className="ew-kv-label">Oldest pending publication</div>
                <div className="ew-kv-value">{formatAgeSeconds(data.oldest_pending_publication_seconds)}</div>
              </div>
            </div>
          </div>

          {data.capacity && (
            <div className="ew-card">
              <h2 className="ew-card-title">Global Capacity Counters</h2>
              <div className="ew-grid ew-grid-kv">
                <div>
                  <div className="ew-kv-label">Active jobs / limit</div>
                  <div className="ew-kv-value">
                    {data.capacity.active_jobs} / {data.capacity.max_active_jobs}
                  </div>
                </div>
                <div>
                  <div className="ew-kv-label">Actual logical bytes</div>
                  <div className="ew-kv-value">{formatBytes(data.capacity.actual_logical_bytes)}</div>
                </div>
                <div>
                  <div className="ew-kv-label">Reserved logical bytes</div>
                  <div className="ew-kv-value">{formatBytes(data.capacity.reserved_logical_bytes)}</div>
                </div>
                <div>
                  <div className="ew-kv-label">Max logical bytes</div>
                  <div className="ew-kv-value">{formatBytes(data.capacity.max_logical_bytes)}</div>
                </div>
                <div>
                  <div className="ew-kv-label">Integrity gate</div>
                  <div className="ew-kv-value">
                    <StatusBadge
                      label={data.capacity.integrity_blocked ? 'BLOCKED' : 'HEALTHY'}
                      tone={data.capacity.integrity_blocked ? 'danger' : 'ok'}
                    />
                  </div>
                </div>
              </div>
            </div>
          )}
        </>
      )}
    </section>
  );
}
