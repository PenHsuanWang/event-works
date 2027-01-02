import { useRuntimeStatusQuery } from '../../api/queries';
import type { DependencyObservationResponse } from '../../api/types';
import {
  DataTable,
  ErrorBanner,
  FreshnessBar,
  StatusBadge,
  dependencyStatusTone,
  type DataTableColumn,
} from '../../ui';
import { ApiErrorAlert } from '../shared/ApiErrorAlert';

const DEP_COLUMNS: ReadonlyArray<DataTableColumn<DependencyObservationResponse>> = [
  {
    key: 'name',
    header: 'Dependency',
    render: (d) => <span className="ew-mono">{d.name}</span>,
  },
  {
    key: 'status',
    header: 'Observed Status',
    render: (d) => <StatusBadge label={d.status.toUpperCase()} tone={dependencyStatusTone(d.status)} />,
  },
  {
    key: 'observed_at',
    header: 'Last Observed (UTC)',
    render: (d) => <span className="ew-mono">{d.observed_at ?? 'Never observed'}</span>,
  },
];

export function RuntimeStatusPage({ externalMetricsUrl }: { externalMetricsUrl?: string }) {
  const query = useRuntimeStatusQuery();
  const data = query.data;

  return (
    <section aria-labelledby="runtime-heading">
      <div className="ew-page-header">
        <div>
          <h1 id="runtime-heading" className="ew-page-title">
            Runtime & Dependency Health
          </h1>
          <p className="ew-page-subtitle">
            Global runtime bounds, slot occupancy, and cached dependency observations (requires{' '}
            <code>ops:runtime:read</code>).
          </p>
        </div>
        <div className="ew-row-actions">
          {externalMetricsUrl && (
            <a
              className="ew-btn"
              href={externalMetricsUrl}
              target="_blank"
              rel="noopener noreferrer"
            >
              External Metrics Dashboard
            </a>
          )}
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

      {query.isError && <ApiErrorAlert error={query.error} resourceLabel="runtime status" />}

      {query.isPending && !data && (
        <div className="ew-card" role="status" aria-live="polite">
          Loading runtime status…
        </div>
      )}

      {data && (
        <>
          {data.integrity_blocked && (
            <ErrorBanner
              title="Capacity integrity gate is BLOCKED"
              message="Runtime admission and retries are halted pending authorized reconciliation."
              code="CAPACITY_INTEGRITY_BLOCKED"
              tone="danger"
            />
          )}

          <div className="ew-card">
            <h2 className="ew-card-title">Runtime Identity & Readiness</h2>
            <div className="ew-grid ew-grid-kv">
              <div>
                <div className="ew-kv-label">Build version</div>
                <div className="ew-kv-value ew-mono">{data.version}</div>
              </div>
              <div>
                <div className="ew-kv-label">Profile</div>
                <div className="ew-kv-value ew-mono">{data.profile}</div>
              </div>
              <div>
                <div className="ew-kv-label">Readiness</div>
                <div className="ew-kv-value">
                  <StatusBadge label={data.ready ? 'READY' : 'NOT READY'} tone={data.ready ? 'ok' : 'danger'} />
                </div>
              </div>
              <div>
                <div className="ew-kv-label">Config generation</div>
                <div className="ew-kv-value ew-mono">{data.config_generation}</div>
              </div>
              <div>
                <div className="ew-kv-label">Worker slots</div>
                <div className="ew-kv-value">
                  {data.active_workers} / {data.limits.worker_slots}
                </div>
              </div>
              <div>
                <div className="ew-kv-label">Relay slots</div>
                <div className="ew-kv-value">
                  {data.active_publishers} / {data.limits.relay_slots}
                </div>
              </div>
            </div>
          </div>

          <div className="ew-card">
            <h2 className="ew-card-title">Cached Dependency Observations</h2>
            <DataTable
              caption="Dependency observations"
              columns={DEP_COLUMNS}
              rows={data.dependencies}
              rowKey={(d) => d.name}
              emptyMessage="No dependency observations reported."
            />
          </div>

          <div className="ew-card">
            <h2 className="ew-card-title">Configured Safe Bounds</h2>
            <div className="ew-grid ew-grid-kv">
              <div>
                <div className="ew-kv-label">Max active jobs</div>
                <div className="ew-kv-value ew-mono">{data.limits.max_active_jobs}</div>
              </div>
              <div>
                <div className="ew-kv-label">Max logical bytes</div>
                <div className="ew-kv-value ew-mono">{data.limits.max_logical_bytes}</div>
              </div>
              <div>
                <div className="ew-kv-label">Max HTTP body bytes</div>
                <div className="ew-kv-value ew-mono">{data.limits.max_body_bytes}</div>
              </div>
              <div>
                <div className="ew-kv-label">Max payload bytes</div>
                <div className="ew-kv-value ew-mono">{data.limits.max_payload_bytes}</div>
              </div>
              <div>
                <div className="ew-kv-label">Page limit (default / max)</div>
                <div className="ew-kv-value ew-mono">
                  {data.limits.default_page_limit} / {data.limits.max_page_limit}
                </div>
              </div>
            </div>
          </div>
        </>
      )}
    </section>
  );
}
