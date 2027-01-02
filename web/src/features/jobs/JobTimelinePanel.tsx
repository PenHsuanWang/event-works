import { useState } from 'react';
import { Link } from 'react-router';
import { useJobEventsQuery } from '../../api/queries';
import type { TimelineEntryResponse } from '../../api/types';
import { CursorPagination, DataTable, StatusBadge, type DataTableColumn } from '../../ui';
import { ApiErrorAlert } from '../shared/ApiErrorAlert';

const COLUMNS: ReadonlyArray<DataTableColumn<TimelineEntryResponse>> = [
  {
    key: 'seq_id',
    header: 'Seq',
    render: (e) => <span className="ew-mono">#{e.seq_id}</span>,
  },
  {
    key: 'transition',
    header: 'Transition',
    render: (e) => <span className="ew-mono">{e.transition}</span>,
  },
  {
    key: 'at',
    header: 'At (UTC)',
    render: (e) => <span className="ew-mono">{e.at}</span>,
  },
  {
    key: 'actor',
    header: 'Actor',
    render: (e) => (
      <div className="ew-row-actions">
        <span className="ew-mono">{e.actor || 'system'}</span>
        {e.actor_redacted && <StatusBadge label="REDACTED" tone="neutral" />}
      </div>
    ),
  },
  {
    key: 'reason',
    header: 'Reason / Audit',
    render: (e) => (
      <div>
        {e.reason_redacted ? (
          <StatusBadge label="REASON REDACTED" tone="neutral" />
        ) : (
          <span>{e.reason || '—'}</span>
        )}
        {e.audit_id && <div className="ew-kv-label ew-mono">audit: {e.audit_id}</div>}
      </div>
    ),
  },
  {
    key: 'meta',
    header: 'Gen / Attempt / Fence',
    render: (e) => (
      <span className="ew-mono">
        g={e.generation ?? '—'} a={e.attempt ?? '—'} f={e.fence ?? '—'}
      </span>
    ),
  },
  {
    key: 'event_id',
    header: 'Event',
    render: (e) =>
      e.event_id ? (
        <Link to={`/publications/${encodeURIComponent(e.event_id)}`} className="ew-mono">
          {e.event_id}
        </Link>
      ) : (
        '—'
      ),
  },
];

export interface JobTimelinePanelProps {
  jobId: string;
  pollActive: boolean;
}

export function JobTimelinePanel({ jobId, pollActive }: JobTimelinePanelProps) {
  const [cursor, setCursor] = useState<string | undefined>(undefined);
  const [pageNumber, setPageNumber] = useState(1);

  const query = useJobEventsQuery(jobId, { limit: 50, cursor }, pollActive);
  const resetPage = () => {
    setCursor(undefined);
    setPageNumber(1);
  };

  return (
    <div className="ew-card">
      <div className="ew-page-header" style={{ marginBottom: '12px' }}>
        <h2 className="ew-card-title" style={{ margin: 0 }}>
          Lifecycle Timeline
        </h2>
        <button
          type="button"
          className="ew-btn"
          onClick={() => void query.refetch()}
          disabled={query.isFetching}
        >
          {query.isFetching ? 'Refreshing…' : 'Refresh timeline'}
        </button>
      </div>

      {query.isError && (
        <ApiErrorAlert error={query.error} resourceLabel="job timeline" onResetCursor={resetPage} />
      )}

      <DataTable
        caption="Job lifecycle timeline"
        columns={COLUMNS}
        rows={query.data?.items ?? []}
        rowKey={(e) => String(e.seq_id)}
        loading={query.isPending}
        emptyMessage="No timeline transitions recorded."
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
    </div>
  );
}
