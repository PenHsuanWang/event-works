import type { ReactNode } from 'react';
import { isApiError } from '../../api/errors';
import { ErrorBanner } from '../../ui';

export interface ApiErrorAlertProps {
  error: unknown;
  resourceLabel?: string;
  onResetCursor?: () => void;
  action?: ReactNode;
}

export function ApiErrorAlert({
  error,
  resourceLabel = 'resource',
  onResetCursor,
  action,
}: ApiErrorAlertProps) {
  if (!error) {
    return null;
  }

  if (isApiError(error)) {
    if (error.rawNotFoundNonJson) {
      return (
        <ErrorBanner
          title="Operations API unavailable (Foundation health-only mode)"
          message="The backend returned HTTP 404 for /api/v1/*. Ensure EVENTWORKS_BUSINESS_ENABLED=true with a validated configuration before using the Operations Portal."
          status={404}
          code="BUSINESS_API_DISABLED"
          tone="warn"
          action={action}
        />
      );
    }

    if (error.status === 403) {
      return (
        <ErrorBanner
          title="Access not permitted"
          message={`Your verified session does not hold the required server capability for this ${resourceLabel}.`}
          status={error.status}
          code={error.code}
          correlationId={error.correlationId || undefined}
          tone="warn"
          action={action}
        />
      );
    }

    if (error.status === 404) {
      return (
        <ErrorBanner
          title="Not found or inaccessible"
          message={`The requested ${resourceLabel} does not exist or is not visible within your authorized scope.`}
          status={error.status}
          code={error.code}
          correlationId={error.correlationId || undefined}
          tone="info"
          action={action}
        />
      );
    }

    if (error.code === 'INVALID_CURSOR' && onResetCursor) {
      return (
        <ErrorBanner
          title="Pagination cursor expired or mismatched"
          message={error.message}
          status={error.status}
          code={error.code}
          correlationId={error.correlationId || undefined}
          tone="warn"
          action={
            <button type="button" className="ew-btn" onClick={onResetCursor}>
              Reset to first page
            </button>
          }
        />
      );
    }

    return (
      <ErrorBanner
        title={error.status === 503 ? 'Service temporarily unavailable' : 'Request failed'}
        message={error.message}
        status={error.status}
        code={error.code}
        correlationId={error.correlationId || undefined}
        retryAfterSeconds={error.retryAfterSeconds}
        tone={error.status === 429 || error.status === 503 ? 'warn' : 'danger'}
        action={action}
      />
    );
  }

  return (
    <ErrorBanner
      title="Network or request error"
      message={error instanceof Error ? error.message : 'Unable to reach EventWorks API.'}
      tone="danger"
      action={action}
    />
  );
}
