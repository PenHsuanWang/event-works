import { useState } from 'react';
import { usePipelinesQuery } from '../../api/queries';
import type { PipelineResponse } from '../../api/types';
import { CursorPagination, DataTable, FreshnessBar, StatusBadge, type DataTableColumn } from '../../ui';
import { ApiErrorAlert } from '../shared/ApiErrorAlert';

const COLUMNS: ReadonlyArray<DataTableColumn<PipelineResponse>> = [
  {
    key: 'name',
    header: 'Pipeline',
    render: (p) => <span className="ew-mono">{p.name}</span>,
  },
  {
    key: 'status',
    header: 'Status',
    render: (p) => (
      <StatusBadge label={p.enabled ? 'ENABLED' : 'DISABLED'} tone={p.enabled ? 'ok' : 'neutral'} />
    ),
  },
  {
    key: 'revision',
    header: 'Revision',
    render: (p) => (
      <div>
        <div className="ew-mono">rev {p.revision}</div>
        <div className="ew-kv-label ew-mono" title={p.revision_digest}>
          {p.revision_digest.slice(0, 14)}…
        </div>
      </div>
    ),
  },
  {
    key: 'processor',
    header: 'Processor',
    render: (p) => (
      <span className="ew-mono">
        {p.processor}@{p.version}
      </span>
    ),
  },
  {
    key: 'schemas',
    header: 'Schemas',
    render: (p) => (
      <div className="ew-mono">
        <div>in: {p.input_schema_id}</div>
        <div>out: {p.output_schema_id}</div>
      </div>
    ),
  },
  {
    key: 'event',
    header: 'Event Type',
    render: (p) => (
      <div className="ew-mono">
        <div>{p.event_type}</div>
        <div className="ew-kv-label">schema {p.event_schema_version}</div>
      </div>
    ),
  },
  {
    key: 'attempts',
    header: 'Retry Limits',
    render: (p) => (
      <span>
        proc {p.max_processing_attempts} / pub {p.max_publication_attempts}
      </span>
    ),
  },
  {
    key: 'updated',
    header: 'Updated (UTC)',
    render: (p) => <span className="ew-mono">{p.updated_at}</span>,
  },
];

export function PipelinesPage() {
  const [cursor, setCursor] = useState<string | undefined>(undefined);
  const [pageNumber, setPageNumber] = useState(1);

  const query = usePipelinesQuery({ limit: 50, cursor });
  const resetPage = () => {
    setCursor(undefined);
    setPageNumber(1);
  };

  return (
    <section aria-labelledby="pipelines-heading">
      <div className="ew-page-header">
        <div>
          <h1 id="pipelines-heading" className="ew-page-title">
            Pipelines
          </h1>
          <p className="ew-page-subtitle">
            Read-only authorized pipeline revisions, pinned processors, and approved output contracts.
          </p>
        </div>
        <FreshnessBar
          fetchedAtMs={query.dataUpdatedAt}
          isFetching={query.isFetching}
          isStaleError={Boolean(query.data && query.isError)}
          pollingLabel={cursor ? 'paused on cursor page' : 'polls every 60s'}
          onRefresh={() => void query.refetch()}
        />
      </div>

      {query.isError && (
        <ApiErrorAlert error={query.error} resourceLabel="pipelines" onResetCursor={resetPage} />
      )}

      <DataTable
        caption="Authorized pipelines"
        columns={COLUMNS}
        rows={query.data?.items ?? []}
        rowKey={(p) => `${p.name}:${p.revision}`}
        loading={query.isPending}
        emptyMessage="No authorized pipelines found."
      />

      {query.data && (
        <CursorPagination
          pageNumber={pageNumber}
          hasNext={Boolean(query.data.next_cursor)}
          isFetching={query.isFetching}
          onNext={() => {
            if (query.data?.next_cursor) {
              setCursor(query.data.next_cursor);
              setPageNumber((n) => n + 1);
            }
          }}
          onReset={resetPage}
        />
      )}
    </section>
  );
}
