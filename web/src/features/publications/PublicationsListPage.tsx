import { useState, type FormEvent } from 'react';
import { Link } from 'react-router';
import { usePublicationsListQuery } from '../../api/queries';
import {
  PUBLICATION_STATES,
  type PublicationListParams,
  type PublicationResponse,
  type PublicationState,
} from '../../api/types';
import {
  CursorPagination,
  DataTable,
  ErrorBanner,
  FreshnessBar,
  StatusBadge,
  publicationStatusTone,
  type DataTableColumn,
} from '../../ui';
import { ApiErrorAlert } from '../shared/ApiErrorAlert';
import { validatePairedDateRange } from '../shared/dateRange';

const COLUMNS: ReadonlyArray<DataTableColumn<PublicationResponse>> = [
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
    key: 'job_id',
    header: 'Job ID',
    render: (p) => (
      <Link to={`/jobs/${encodeURIComponent(p.job_id)}`} className="ew-mono">
        {p.job_id}
      </Link>
    ),
  },
  {
    key: 'pipeline',
    header: 'Pipeline / Topic',
    render: (p) => (
      <div className="ew-mono">
        <div>{p.pipeline}</div>
        <div className="ew-kv-label">{p.topic}</div>
      </div>
    ),
  },
  {
    key: 'attempts',
    header: 'Attempts / Gen',
    render: (p) => (
      <span>
        {p.attempts} (g{p.generation}: {p.generation_attempt}/{p.max_attempts})
      </span>
    ),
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
    key: 'failure',
    header: 'Failure Code',
    render: (p) => (p.failure_code ? <span className="ew-mono">{p.failure_code}</span> : '—'),
  },
];

export function PublicationsListPage() {
  const [stateInput, setStateInput] = useState<string>('');
  const [jobIdInput, setJobIdInput] = useState<string>('');
  const [pipelineInput, setPipelineInput] = useState<string>('');
  const [fromInput, setFromInput] = useState<string>('');
  const [toInput, setToInput] = useState<string>('');
  const [filterError, setFilterError] = useState<string | null>(null);

  const [appliedFilters, setAppliedFilters] = useState<Omit<PublicationListParams, 'cursor'>>({ limit: 50 });
  const [cursor, setCursor] = useState<string | undefined>(undefined);
  const [pageNumber, setPageNumber] = useState<number>(1);

  const query = usePublicationsListQuery({ ...appliedFilters, cursor });

  const resetPage = () => {
    setCursor(undefined);
    setPageNumber(1);
  };

  const handleApply = (e: FormEvent) => {
    e.preventDefault();
    const dateCheck = validatePairedDateRange(fromInput, toInput);
    if (!dateCheck.valid) {
      setFilterError(dateCheck.error ?? 'Invalid date range');
      return;
    }
    setFilterError(null);
    setAppliedFilters({
      limit: 50,
      state: stateInput !== '' ? (stateInput as PublicationState) : undefined,
      job_id: jobIdInput.trim() !== '' ? jobIdInput.trim() : undefined,
      pipeline: pipelineInput.trim() !== '' ? pipelineInput.trim() : undefined,
      created_from: dateCheck.created_from,
      created_to: dateCheck.created_to,
    });
    resetPage();
  };

  const handleClear = () => {
    setStateInput('');
    setJobIdInput('');
    setPipelineInput('');
    setFromInput('');
    setToInput('');
    setFilterError(null);
    setAppliedFilters({ limit: 50 });
    resetPage();
  };

  return (
    <section aria-labelledby="publications-heading">
      <div className="ew-page-header">
        <div>
          <h1 id="publications-heading" className="ew-page-title">
            Publications
          </h1>
          <p className="ew-page-subtitle">
            Authorized outbox publication metadata and Kafka broker ACK receipts (raw values and partition keys omitted).
          </p>
        </div>
        <FreshnessBar
          fetchedAtMs={query.dataUpdatedAt}
          isFetching={query.isFetching}
          isStaleError={Boolean(query.data && query.isError)}
          pollingLabel={cursor ? 'paused on cursor page' : 'polls every 15s'}
          onRefresh={() => void query.refetch()}
        />
      </div>

      <form className="ew-filter-bar" onSubmit={handleApply} aria-label="Filter publications">
        <div className="ew-field">
          <label htmlFor="pub-filter-state">State</label>
          <select
            id="pub-filter-state"
            className="ew-select"
            value={stateInput}
            onChange={(e) => setStateInput(e.target.value)}
          >
            <option value="">All states</option>
            {PUBLICATION_STATES.map((s) => (
              <option key={s} value={s}>
                {s}
              </option>
            ))}
          </select>
        </div>

        <div className="ew-field">
          <label htmlFor="pub-filter-job">Job ID</label>
          <input
            id="pub-filter-job"
            type="text"
            className="ew-input ew-mono"
            value={jobIdInput}
            onChange={(e) => setJobIdInput(e.target.value)}
            placeholder="job_..."
          />
        </div>

        <div className="ew-field">
          <label htmlFor="pub-filter-pipeline">Pipeline</label>
          <input
            id="pub-filter-pipeline"
            type="text"
            className="ew-input"
            value={pipelineInput}
            onChange={(e) => setPipelineInput(e.target.value)}
            placeholder="e.g. default-transform"
          />
        </div>

        <div className="ew-field">
          <label htmlFor="pub-filter-from">Created From (UTC)</label>
          <input
            id="pub-filter-from"
            type="text"
            className="ew-input ew-mono"
            value={fromInput}
            onChange={(e) => setFromInput(e.target.value)}
            placeholder="2027-01-01T00:00:00Z"
          />
        </div>

        <div className="ew-field">
          <label htmlFor="pub-filter-to">Created To (UTC)</label>
          <input
            id="pub-filter-to"
            type="text"
            className="ew-input ew-mono"
            value={toInput}
            onChange={(e) => setToInput(e.target.value)}
            placeholder="2027-01-02T00:00:00Z"
          />
        </div>

        <div className="ew-row-actions">
          <button type="submit" className="ew-btn ew-btn-primary">
            Apply filters
          </button>
          <button type="button" className="ew-btn" onClick={handleClear}>
            Clear
          </button>
        </div>
      </form>

      {filterError && <ErrorBanner title="Invalid filter" message={filterError} tone="warn" />}

      {query.isError && (
        <ApiErrorAlert error={query.error} resourceLabel="publications" onResetCursor={resetPage} />
      )}

      <DataTable
        caption="Authorized publications"
        columns={COLUMNS}
        rows={query.data?.items ?? []}
        rowKey={(p) => p.event_id}
        loading={query.isPending}
        emptyMessage="No publications match the current authorized scope and filters."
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
