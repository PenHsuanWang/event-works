import { useState } from 'react';

export interface RawJsonViewerProps {
  label: string;
  formattedJson: string;
  rawBytesText: string;
  meta?: string;
}

export function RawJsonViewer({ label, formattedJson, rawBytesText, meta }: RawJsonViewerProps) {
  const [copied, setCopied] = useState(false);

  const handleCopy = async () => {
    try {
      if (navigator.clipboard && typeof navigator.clipboard.writeText === 'function') {
        await navigator.clipboard.writeText(rawBytesText);
        setCopied(true);
        window.setTimeout(() => setCopied(false), 1800);
      }
    } catch {
      // Clipboard unavailable in restricted browser context; fail silently without logging payload.
    }
  };

  return (
    <div>
      <div className="ew-page-header" style={{ marginBottom: '8px' }}>
        <div>
          <strong>{label}</strong>
          {meta && <div className="ew-kv-label ew-mono">{meta}</div>}
        </div>
        <button type="button" className="ew-btn" onClick={() => void handleCopy()}>
          {copied ? 'Copied exact JSON' : 'Copy raw JSON'}
        </button>
      </div>
      <pre className="ew-json-pre ew-mono" aria-label={`${label} JSON payload`}>
        <code>{formattedJson}</code>
      </pre>
    </div>
  );
}
