import { useState, type FormEvent } from 'react';
import { Link } from 'react-router';
import { useJobsListQuery } from '../../api/queries';
import { JOB_STATES, type JobListParams, type JobResponse, type JobState } from '../../api/types';
import {
  CursorPagination,
  DataTable,
  ErrorBanner,
  FreshnessBar,
  StatusBadge,
  jobStatusTone,
  type DataTableColumn,
} from '../../ui';
import { ApiErrorAlert } from '../shared/ApiErrorAlert';
import { validatePairedDateRange } from '../shared/dateRange';

const COLUMNS: ReadonlyArray<DataTableColumn<JobResponse>> = [
  {
    key: 'job_id',
    header: 'Job ID',
    render: (j) => (
      <Link to={`/jobs/${encodeURIComponent(j.job_id)}`} className="ew-mono">
        {j.job_id}
      </Link>
    ),
  },
  {
    key: 'status',
    header: 'Status',
    render: (j) => <StatusBadge label={j.status} tone={jobStatusTone(j.status)} />,
  },
  {
    key: 'pipeline',
    header: 'Pipeline / Rev',
    render: (j) => (
      <span className="ew-mono">
        {j.pipeline ?? '—'} {j.revision ? `(r${j.revision})` : ''}
      </span>
    ),
  },
  {
    key: 'attempts',
    header: 'Attempts (Proc / Pub)',
    render: (j) => (
      <span>
        {j.processing_attempts ?? 0} / {j.publication_attempts ?? 0}
      </span>
    ),
  },
  {
    key: 'failure',
    header: 'Failure Code',
    render: (j) => (j.failure_code ? <span className="ew-mono">{j.failure_code}</span> : '—'),
  },
  {
    key: 'created',
    header: 'Created (UTC)',
    render: (j) => <span className="ew-mono">{j.created_at ?? '—'}</span>,
  },
  {
    key: 'updated',
    header: 'Updated (UTC)',
    render: (j) => <span className="ew-mono">{j.updated_at ?? '—'}</span>,
  },
];

export function JobsListPage() {
  const [statusInput, setStatusInput] = useState<string>('');
  const [pipelineInput, setPipelineInput] = useState<string>('');
  const [fromInput, setFromInput] = useState<string>('');
  const [toInput, setToInput] = useState<string>('');
  const [limitInput, setLimitInput] = useState<number>(50);
  const [filterError, setFilterError] = useState<string | null>(null);

  const [appliedFilters, setAppliedFilters] = useState<Omit<JobListParams, 'cursor'>>({ limit: 50 });
  const [cursor, setCursor] = useState<string | undefined>(undefined);
  const [pageNumber, setPageNumber] = useState<number>(1);

  const query = useJobsListQuery({ ...appliedFilters, cursor });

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
      limit: limitInput,
      status: statusInput !== '' ? (statusInput as JobState) : undefined,
      pipeline: pipelineInput.trim() !== '' ? pipelineInput.trim() : undefined,
      created_from: dateCheck.created_from,
      created_to: dateCheck.created_to,
    });
    resetPage();
  };

  const handleClear = () => {
    setStatusInput('');
    setPipelineInput('');
    setFromInput('');
    setToInput('');
    setLimitInput(50);
    setFilterError(null);
    setAppliedFilters({ limit: 50 });
    resetPage();
  };

  return (
    <section aria-labelledby="jobs-heading">
      <div className="ew-page-header">
        <div>
          <h1 id="jobs-heading" className="ew-page-title">
            Jobs
          </h1>
          <p className="ew-page-subtitle">
            Authorized durable jobs ordered by keyset cursor pagination.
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

      <form className="ew-filter-bar" onSubmit={handleApply} aria-label="Filter jobs">
        <div className="ew-field">
          <label htmlFor="jobs-filter-status">Status</label>
          <select
            id="jobs-filter-status"
            className="ew-select"
            value={statusInput}
            onChange={(e) => setStatusInput(e.target.value)}
          >
            <option value="">All statuses</option>
            {JOB_STATES.map((s) => (
              <option key={s} value={s}>
                {s}
              </option>
            ))}
          </select>
        </div>

        <div className="ew-field">
          <label htmlFor="jobs-filter-pipeline">Pipeline</label>
          <input
            id="jobs-filter-pipeline"
            type="text"
            className="ew-input"
            value={pipelineInput}
            onChange={(e) => setPipelineInput(e.target.value)}
            placeholder="e.g. default-transform"
          />
        </div>

        <div className="ew-field">
          <label htmlFor="jobs-filter-from">Created From (UTC RFC3339)</label>
          <input
            id="jobs-filter-from"
            type="text"
            className="ew-input ew-mono"
            value={fromInput}
            onChange={(e) => setFromInput(e.target.value)}
            placeholder="2027-01-01T00:00:00Z"
          />
        </div>

        <div className="ew-field">
          <label htmlFor="jobs-filter-to">Created To (UTC RFC3339)</label>
          <input
            id="jobs-filter-to"
            type="text"
            className="ew-input ew-mono"
            value={toInput}
            onChange={(e) => setToInput(e.target.value)}
            placeholder="2027-01-02T00:00:00Z"
          />
        </div>

        <div className="ew-field">
          <label htmlFor="jobs-filter-limit">Page Size</label>
          <select
            id="jobs-filter-limit"
            className="ew-select"
            value={limitInput}
            onChange={(e) => setLimitInput(Number(e.target.value))}
          >
            <option value={20}>20</option>
            <option value={50}>50</option>
            <option value={100}>100</option>
            <option value={200}>200</option>
          </select>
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
        <ApiErrorAlert error={query.error} resourceLabel="jobs" onResetCursor={resetPage} />
      )}

      <DataTable
        caption="Authorized jobs"
        columns={COLUMNS}
        rows={query.data?.items ?? []}
        rowKey={(j) => j.job_id}
        loading={query.isPending}
        emptyMessage="No jobs match the current authorized scope and filters."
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
