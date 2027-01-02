export interface FreshnessBarProps {
  observedAt?: string;
  fetchedAtMs?: number;
  isFetching?: boolean;
  isStaleError?: boolean;
  pollingLabel?: string;
  onRefresh: () => void;
}

export function FreshnessBar({
  observedAt,
  fetchedAtMs,
  isFetching = false,
  isStaleError = false,
  pollingLabel,
  onRefresh,
}: FreshnessBarProps) {
  const fetchedIso = fetchedAtMs && fetchedAtMs > 0 ? new Date(fetchedAtMs).toISOString() : undefined;

  return (
    <div className="ew-freshness" aria-live="polite">
      {observedAt && (
        <span>
          Observed: <span className="ew-mono">{observedAt}</span>
        </span>
      )}
      {!observedAt && fetchedIso && (
        <span>
          Updated: <span className="ew-mono">{fetchedIso}</span>
        </span>
      )}
      {pollingLabel && <span>({pollingLabel})</span>}
      {isStaleError && (
        <span className="ew-badge ew-badge-warn" role="status">
          ▲ Stale snapshot
        </span>
      )}
      <button type="button" className="ew-btn" onClick={onRefresh} disabled={isFetching}>
        {isFetching ? 'Refreshing…' : 'Refresh'}
      </button>
    </div>
  );
}
