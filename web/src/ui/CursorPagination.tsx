export interface CursorPaginationProps {
  pageNumber: number;
  hasNext: boolean;
  isFetching?: boolean;
  onNext: () => void;
  onReset: () => void;
}

export function CursorPagination({
  pageNumber,
  hasNext,
  isFetching = false,
  onNext,
  onReset,
}: CursorPaginationProps) {
  return (
    <nav className="ew-pagination" aria-label="Pagination">
      <span className="ew-kv-label">
        Page {pageNumber}
        {hasNext ? ' (more available)' : ' (end of results)'}
      </span>
      <div className="ew-row-actions">
        <button
          type="button"
          className="ew-btn"
          onClick={onReset}
          disabled={pageNumber <= 1 || isFetching}
        >
          First page
        </button>
        <button
          type="button"
          className="ew-btn ew-btn-primary"
          onClick={onNext}
          disabled={!hasNext || isFetching}
        >
          {isFetching ? 'Loading…' : 'Next page'}
        </button>
      </div>
    </nav>
  );
}
