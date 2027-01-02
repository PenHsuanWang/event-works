export type StatusTone = 'ok' | 'info' | 'warn' | 'danger' | 'neutral';

export interface StatusBadgeProps {
  label: string;
  tone: StatusTone;
  symbol?: string;
}

const DEFAULT_SYMBOLS: Record<StatusTone, string> = {
  ok: '●',
  info: '◐',
  warn: '▲',
  danger: '✕',
  neutral: '○',
};

export function StatusBadge({ label, tone, symbol }: StatusBadgeProps) {
  return (
    <span className={`ew-badge ew-badge-${tone}`} data-status={label}>
      <span aria-hidden="true">{symbol ?? DEFAULT_SYMBOLS[tone]}</span>
      <span>{label}</span>
    </span>
  );
}

export function jobStatusTone(status: string): StatusTone {
  switch (status) {
    case 'COMPLETED':
      return 'ok';
    case 'ACCEPTED':
    case 'PROCESSING':
    case 'PUBLISH_PENDING':
      return 'info';
    case 'PROCESS_RETRYING':
    case 'PUBLISH_RETRYING':
      return 'warn';
    case 'PROCESSING_FAILED':
    case 'PUBLISH_FAILED':
      return 'danger';
    default:
      return 'neutral';
  }
}

export function publicationStatusTone(status: string): StatusTone {
  switch (status) {
    case 'ACKED':
      return 'ok';
    case 'PENDING':
    case 'SENDING':
      return 'info';
    case 'RETRYING':
      return 'warn';
    case 'FAILED':
      return 'danger';
    default:
      return 'neutral';
  }
}

export function dependencyStatusTone(status: string): StatusTone {
  switch (status) {
    case 'up':
      return 'ok';
    case 'degraded':
      return 'warn';
    case 'down':
      return 'danger';
    case 'disabled':
    case 'unknown':
    default:
      return 'neutral';
  }
}
