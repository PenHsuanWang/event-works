import { useState, type FormEvent } from 'react';
import { isApiError } from '../../api/errors';
import { useRetryJobProcessingMutation, useRetryPublicationMutation } from '../../api/mutations';
import type { RetryResponse } from '../../api/types';
import { ConfirmDialog, ErrorBanner } from '../../ui';
import { ApiErrorAlert } from '../shared/ApiErrorAlert';

export interface RetryControlProps {
  phase: 'PROCESSING' | 'PUBLICATION';
  targetId: string;
  expectedGeneration: number;
  eligible: boolean;
  onRefreshSnapshot: () => void;
}

function hasControlCharacter(s: string): boolean {
  for (let i = 0; i < s.length; i++) {
    const code = s.charCodeAt(i);
    if (code <= 0x1f || code === 0x7f) {
      return true;
    }
  }
  return false;
}

export function validateRetryReason(raw: string): { valid: boolean; trimmed: string; error?: string } {
  const trimmed = raw.trim();
  const byteLen = new TextEncoder().encode(trimmed).length;
  if (byteLen < 1) {
    return { valid: false, trimmed, error: 'An operator retry reason is required (1–256 UTF-8 bytes).' };
  }
  if (byteLen > 256) {
    return { valid: false, trimmed, error: `Retry reason exceeds 256 UTF-8 bytes (currently ${byteLen}).` };
  }
  if (hasControlCharacter(trimmed)) {
    return { valid: false, trimmed, error: 'Retry reason must not contain control characters.' };
  }
  return { valid: true, trimmed };
}

export function RetryControl({
  phase,
  targetId,
  expectedGeneration,
  eligible,
  onRefreshSnapshot,
}: RetryControlProps) {
  const [open, setOpen] = useState(false);
  const [reason, setReason] = useState('');
  const [validationError, setValidationError] = useState<string | null>(null);
  const [receipt, setReceipt] = useState<RetryResponse | null>(null);

  const jobMutation = useRetryJobProcessingMutation(targetId);
  const pubMutation = useRetryPublicationMutation(targetId);
  const activeMutation = phase === 'PROCESSING' ? jobMutation : pubMutation;

  const buttonLabel =
    phase === 'PROCESSING' ? 'Retry processing' : 'Retry publication';

  const handleClose = () => {
    if (activeMutation.isPending) {
      return;
    }
    setOpen(false);
    setValidationError(null);
  };

  const handleSubmit = async (e: FormEvent) => {
    e.preventDefault();
    const check = validateRetryReason(reason);
    if (!check.valid) {
      setValidationError(check.error ?? 'Invalid reason');
      return;
    }
    setValidationError(null);
    try {
      const res = await activeMutation.mutateAsync({
        reason: check.trimmed,
        expected_generation: expectedGeneration,
      });
      setReceipt(res);
      setReason('');
      setOpen(false);
    } catch (err: unknown) {
      if (isApiError(err) && err.status === 409) {
        // Refresh authoritative snapshot on stale generation or state conflict.
        onRefreshSnapshot();
      }
    }
  };

  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: '8px', alignItems: 'flex-end' }}>
      {eligible && (
        <button
          type="button"
          className="ew-btn ew-btn-danger"
          onClick={() => {
            activeMutation.reset();
            setValidationError(null);
            setOpen(true);
          }}
        >
          {buttonLabel}
        </button>
      )}

      {receipt && (
        <div className="ew-banner ew-banner-ok" role="status" aria-live="polite" style={{ marginBottom: 0 }}>
          <strong>Audited retry accepted (HTTP 202 — not yet completed)</strong>
          <div className="ew-mono" style={{ fontSize: '12px' }}>
            audit_id={receipt.audit_id} transition={receipt.accepted_transition} status={receipt.status}{' '}
            gen={receipt.previous_generation}→{receipt.new_generation} observed_at={receipt.observed_at}
          </div>
        </div>
      )}

      <ConfirmDialog
        open={open}
        title={phase === 'PROCESSING' ? 'Confirm Audited Processing Retry' : 'Confirm Audited Publication Retry'}
        onClose={handleClose}
      >
        <p style={{ marginTop: 0 }}>
          {phase === 'PROCESSING'
            ? 'This will requeue the failed job for processing under a new generation and record an immutable audit entry.'
            : 'This will requeue the immutable outbox event for Kafka delivery with the exact same event_id without rerunning the processor.'}
        </p>
        <div className="ew-kv-label ew-mono" style={{ marginBottom: '12px' }}>
          target={targetId} · phase={phase} · expected_generation={expectedGeneration}
        </div>

        {validationError && <ErrorBanner title="Invalid retry input" message={validationError} tone="warn" />}

        {activeMutation.isError && (
          <>
            {isApiError(activeMutation.error) && activeMutation.error.status === 503 ? (
              <ErrorBanner
                title="Retry commit outcome may be ambiguous (HTTP 503)"
                message="Do not blindly resubmit. Refresh the job timeline and status first to verify whether the retry audit committed."
                status={503}
                code={activeMutation.error.code}
                correlationId={activeMutation.error.correlationId || undefined}
                retryAfterSeconds={activeMutation.error.retryAfterSeconds}
                tone="warn"
                action={
                  <button type="button" className="ew-btn" onClick={onRefreshSnapshot}>
                    Refresh authoritative state
                  </button>
                }
              />
            ) : (
              <ApiErrorAlert error={activeMutation.error} resourceLabel="retry operation" />
            )}
          </>
        )}

        <form onSubmit={(e) => void handleSubmit(e)}>
          <div className="ew-field">
            <label htmlFor="ew-retry-reason">Operator reason (required, 1–256 UTF-8 bytes)</label>
            <textarea
              id="ew-retry-reason"
              className="ew-textarea"
              rows={3}
              value={reason}
              onChange={(e) => setReason(e.target.value)}
              placeholder="e.g. Downstream broker recovered after maintenance window"
              required
            />
          </div>
          <div className="ew-dialog-actions">
            <button
              type="button"
              className="ew-btn"
              onClick={handleClose}
              disabled={activeMutation.isPending}
            >
              Cancel
            </button>
            <button
              type="submit"
              className="ew-btn ew-btn-danger"
              disabled={activeMutation.isPending}
            >
              {activeMutation.isPending ? 'Submitting…' : `Confirm ${buttonLabel.toLowerCase()}`}
            </button>
          </div>
        </form>
      </ConfirmDialog>
    </div>
  );
}
