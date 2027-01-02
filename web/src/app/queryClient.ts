import { QueryClient } from '@tanstack/react-query';

export interface RetryableHttpErrorLike {
  status?: number;
  retryable?: boolean;
  retryAfterSeconds?: number;
}

export function shouldRetryQuery(failureCount: number, error: unknown): boolean {
  if (failureCount >= 2) {
    return false;
  }
  const err = error as RetryableHttpErrorLike | null | undefined;
  if (err && typeof err.status === 'number') {
    // Only retry transient 503 dependency unavailable; never retry 4xx or 500.
    return err.status === 503;
  }
  if (err && typeof err.retryable === 'boolean') {
    return err.retryable;
  }
  // Network/abort errors: do not retry AbortError.
  if (error instanceof DOMException && error.name === 'AbortError') {
    return false;
  }
  return true;
}

export function computeQueryRetryDelay(attemptIndex: number, error: unknown): number {
  const err = error as RetryableHttpErrorLike | null | undefined;
  if (err && typeof err.retryAfterSeconds === 'number' && err.retryAfterSeconds > 0) {
    return Math.min(err.retryAfterSeconds * 1000, 10_000);
  }
  return Math.min(1000 * 2 ** attemptIndex, 4000);
}

export function createPortalQueryClient(): QueryClient {
  return new QueryClient({
    defaultOptions: {
      queries: {
        retry: shouldRetryQuery,
        retryDelay: computeQueryRetryDelay,
        refetchOnWindowFocus: true,
        refetchOnReconnect: true,
        refetchIntervalInBackground: false,
        staleTime: 0,
        gcTime: 60_000,
      },
      mutations: {
        // Never auto-retry audited state-changing POST /*/retry mutations.
        retry: false,
      },
    },
  });
}
