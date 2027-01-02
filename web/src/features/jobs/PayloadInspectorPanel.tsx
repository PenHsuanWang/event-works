import { useState } from 'react';
import { isApiError } from '../../api/errors';
import { useJobInputQuery, useJobResultQuery } from '../../api/queries';
import { ErrorBanner, RawJsonViewer } from '../../ui';
import { ApiErrorAlert } from '../shared/ApiErrorAlert';

export interface PayloadInspectorPanelProps {
  jobId: string;
}

type PayloadTab = 'input' | 'result';

function PayloadErrorState({ kind, error }: { kind: PayloadTab; error: unknown }) {
  if (isApiError(error)) {
    if (error.status === 410) {
      return (
        <ErrorBanner
          title={`Retained ${kind} payload purged (HTTP 410)`}
          message={`This authorized job's ${kind} payload has been purged according to authoritative retention tombstone evidence.`}
          status={410}
          code={error.code}
          correlationId={error.correlationId || undefined}
          tone="info"
        />
      );
    }
    if (error.status === 409 && error.code === 'RESULT_NOT_READY') {
      return (
        <ErrorBanner
          title="Processed result not yet available (HTTP 409)"
          message="Processing has not committed a validated result for this job in its current state."
          status={409}
          code={error.code}
          correlationId={error.correlationId || undefined}
          tone="info"
        />
      );
    }
    if (error.status === 403) {
      return (
        <ErrorBanner
          title="Payload read permission required (HTTP 403)"
          message={`Inspecting retained ${kind} bytes requires the separate jobs:read:payload capability within your authorized scope.`}
          status={403}
          code={error.code}
          correlationId={error.correlationId || undefined}
          tone="warn"
        />
      );
    }
  }
  return <ApiErrorAlert error={error} resourceLabel={`job ${kind} payload`} />;
}

export function PayloadInspectorPanel({ jobId }: PayloadInspectorPanelProps) {
  const [activeTab, setActiveTab] = useState<PayloadTab>('input');
  const [requestedInputJobId, setRequestedInputJobId] = useState<string | null>(null);
  const [requestedResultJobId, setRequestedResultJobId] = useState<string | null>(null);

  const loadInput = requestedInputJobId === jobId;
  const loadResult = requestedResultJobId === jobId;

  const inputQuery = useJobInputQuery(jobId, loadInput);
  const resultQuery = useJobResultQuery(jobId, loadResult);

  const handleLoadInput = () => {
    setRequestedInputJobId(jobId);
    if (inputQuery.isError && !inputQuery.isFetching) {
      void inputQuery.refetch();
    }
  };

  const handleReloadInput = () => {
    if (!inputQuery.isFetching) {
      void inputQuery.refetch();
    }
  };

  const handleLoadResult = () => {
    setRequestedResultJobId(jobId);
    if (resultQuery.isError && !resultQuery.isFetching) {
      void resultQuery.refetch();
    }
  };

  const handleReloadResult = () => {
    if (!resultQuery.isFetching) {
      void resultQuery.refetch();
    }
  };

  return (
    <div className="ew-card">
      <h2 className="ew-card-title">Authorized Payload Inspection</h2>
      <p className="ew-kv-label" style={{ marginTop: 0, marginBottom: '12px' }}>
        Retained input and result payloads require separate <code>jobs:read:payload</code> authorization and are
        loaded only on explicit request. Numeric precision beyond 2^53−1 is preserved verbatim.
      </p>

      <div className="ew-tabs" role="tablist" aria-label="Payload inspection tabs">
        <button
          type="button"
          role="tab"
          id="tab-input"
          aria-selected={activeTab === 'input'}
          aria-controls="panel-input"
          className="ew-tab"
          onClick={() => setActiveTab('input')}
          onKeyDown={(e) => {
            if (e.key === 'ArrowRight') {
              setActiveTab('result');
            }
          }}
        >
          Input Payload
        </button>
        <button
          type="button"
          role="tab"
          id="tab-result"
          aria-selected={activeTab === 'result'}
          aria-controls="panel-result"
          className="ew-tab"
          onClick={() => setActiveTab('result')}
          onKeyDown={(e) => {
            if (e.key === 'ArrowLeft') {
              setActiveTab('input');
            }
          }}
        >
          Processed Result
        </button>
      </div>

      {activeTab === 'input' && (
        <div role="tabpanel" id="panel-input" aria-labelledby="tab-input">
          {!loadInput ? (
            <button
              type="button"
              className="ew-btn ew-btn-primary"
              onClick={handleLoadInput}
            >
              Load input payload
            </button>
          ) : (
            <>
              <div className="ew-row-actions" style={{ marginBottom: '10px' }}>
                <button
                  type="button"
                  className="ew-btn"
                  disabled={inputQuery.isFetching}
                  onClick={handleReloadInput}
                >
                  {inputQuery.isFetching ? 'Reloading input payload…' : 'Reload input payload'}
                </button>
              </div>
              {inputQuery.isPending && (
                <p role="status" aria-live="polite">
                  Loading retained input payload…
                </p>
              )}
              {inputQuery.isError && <PayloadErrorState kind="input" error={inputQuery.error} />}
              {!inputQuery.isError && inputQuery.data && (
                <RawJsonViewer
                  label="Retained Input Payload"
                  formattedJson={inputQuery.data.formattedDataJson}
                  rawBytesText={inputQuery.data.rawDataJson}
                  meta={`recorded_at=${inputQuery.data.recorded_at} rev=${inputQuery.data.revision}`}
                />
              )}
            </>
          )}
        </div>
      )}

      {activeTab === 'result' && (
        <div role="tabpanel" id="panel-result" aria-labelledby="tab-result">
          {!loadResult ? (
            <button
              type="button"
              className="ew-btn ew-btn-primary"
              onClick={handleLoadResult}
            >
              Load processed result
            </button>
          ) : (
            <>
              <div className="ew-row-actions" style={{ marginBottom: '10px' }}>
                <button
                  type="button"
                  className="ew-btn"
                  disabled={resultQuery.isFetching}
                  onClick={handleReloadResult}
                >
                  {resultQuery.isFetching ? 'Reloading processed result…' : 'Reload processed result'}
                </button>
              </div>
              {resultQuery.isPending && (
                <p role="status" aria-live="polite">
                  Loading retained processed result…
                </p>
              )}
              {resultQuery.isError && <PayloadErrorState kind="result" error={resultQuery.error} />}
              {!resultQuery.isError && resultQuery.data && (
                <RawJsonViewer
                  label="Retained Processed Result"
                  formattedJson={resultQuery.data.formattedDataJson}
                  rawBytesText={resultQuery.data.rawDataJson}
                  meta={`recorded_at=${resultQuery.data.recorded_at} processor=${resultQuery.data.processor_id ?? '—'}@${resultQuery.data.processor_version ?? '—'}`}
                />
              )}
            </>
          )}
        </div>
      )}
    </div>
  );
}
