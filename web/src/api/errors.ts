import type { ErrorResponse } from './types';

export class ApiError extends Error {
  readonly status: number;
  readonly code: string;
  readonly correlationId: string;
  readonly retryAfterSeconds?: number;
  readonly retryable: boolean;
  readonly rawNotFoundNonJson: boolean;

  constructor(opts: {
    status: number;
    code: string;
    message: string;
    correlationId: string;
    retryAfterSeconds?: number;
    rawNotFoundNonJson?: boolean;
  }) {
    super(opts.message);
    this.name = 'ApiError';
    this.status = opts.status;
    this.code = opts.code;
    this.correlationId = opts.correlationId;
    this.retryAfterSeconds = opts.retryAfterSeconds;
    this.retryable = opts.status === 503;
    this.rawNotFoundNonJson = Boolean(opts.rawNotFoundNonJson);
  }
}

export function isApiError(err: unknown): err is ApiError {
  return err instanceof ApiError;
}

export function parseRetryAfterHeader(headerValue: string | null): number | undefined {
  if (!headerValue) {
    return undefined;
  }
  const trimmed = headerValue.trim();
  if (/^\d+$/.test(trimmed)) {
    const secs = Number.parseInt(trimmed, 10);
    return Number.isFinite(secs) && secs > 0 ? secs : undefined;
  }
  return undefined;
}

export function buildApiErrorFromBody(
  status: number,
  bodyText: string,
  retryAfterHeader: string | null,
): ApiError {
  const retryAfterSeconds = parseRetryAfterHeader(retryAfterHeader);
  if (bodyText.trim() !== '') {
    try {
      const parsed = JSON.parse(bodyText) as Partial<ErrorResponse>;
      if (
        typeof parsed === 'object' &&
        parsed !== null &&
        typeof parsed.code === 'string' &&
        typeof parsed.message === 'string'
      ) {
        return new ApiError({
          status,
          code: parsed.code,
          message: parsed.message,
          correlationId: typeof parsed.correlation_id === 'string' ? parsed.correlation_id : '',
          retryAfterSeconds,
        });
      }
    } catch {
      // Non-JSON error body (e.g. default Go ServeMux 404 in Foundation mode).
    }
  }

  return new ApiError({
    status,
    code: status === 404 ? 'NOT_FOUND' : `HTTP_${status}`,
    message:
      status === 404
        ? 'Endpoint or resource not found (business operations API may be disabled).'
        : `Request failed with HTTP ${status}.`,
    correlationId: '',
    retryAfterSeconds,
    rawNotFoundNonJson: status === 404,
  });
}
