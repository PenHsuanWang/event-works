import type { ReactNode } from 'react';

export interface ErrorBannerProps {
  title: string;
  message: string;
  code?: string;
  status?: number;
  correlationId?: string;
  retryAfterSeconds?: number;
  tone?: 'danger' | 'warn' | 'info';
  action?: ReactNode;
}

export function ErrorBanner({
  title,
  message,
  code,
  status,
  correlationId,
  retryAfterSeconds,
  tone = 'danger',
  action,
}: ErrorBannerProps) {
  return (
    <div className={`ew-banner ew-banner-${tone}`} role="alert" aria-live="assertive">
      <strong>{title}</strong>
      <span>{message}</span>
      {(code || status !== undefined || correlationId || retryAfterSeconds !== undefined) && (
        <div className="ew-mono" style={{ fontSize: '12px' }}>
          {status !== undefined && <span>HTTP {status} </span>}
          {code && <span>code={code} </span>}
          {correlationId && <span>correlation_id={correlationId} </span>}
          {retryAfterSeconds !== undefined && <span>retry_after={retryAfterSeconds}s</span>}
        </div>
      )}
      {action && <div style={{ marginTop: '6px' }}>{action}</div>}
    </div>
  );
}
