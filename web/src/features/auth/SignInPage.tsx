import { useState, type FormEvent } from 'react';
import { useAuth } from '../../auth/AuthContext';
import { ErrorBanner } from '../../ui';

export function SignInPage({ environmentLabel }: { environmentLabel?: string }) {
  const { mode, authError, signIn } = useAuth();
  const [bearerInput, setBearerInput] = useState('');
  const [localError, setLocalError] = useState<string | null>(null);
  const [submitting, setSubmitting] = useState(false);

  const handleBearerSubmit = async (e: FormEvent) => {
    e.preventDefault();
    setLocalError(null);
    setSubmitting(true);
    try {
      await signIn(bearerInput);
      setBearerInput('');
    } catch (err: unknown) {
      setLocalError(err instanceof Error ? err.message : 'Unable to authenticate with provided token');
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <main className="ew-main" style={{ maxWidth: '560px', margin: '48px auto' }}>
      <div className="ew-card">
        <div className="ew-page-header" style={{ marginBottom: '12px' }}>
          <div>
            <h1 className="ew-page-title">EventWorks Operations Portal</h1>
            <p className="ew-page-subtitle">
              Sign in to inspect authorized operational state. Access tokens remain strictly in memory.
            </p>
          </div>
          {environmentLabel && <span className="ew-env-pill">{environmentLabel}</span>}
        </div>

        {(authError || localError) && (
          <ErrorBanner
            title="Authentication required"
            message={localError ?? authError ?? 'Unable to authenticate.'}
            tone="warn"
          />
        )}

        {mode === 'oidc_pkce' ? (
          <div>
            <p>
              Authenticate via your configured OpenID Connect identity provider using Authorization Code Flow with PKCE.
            </p>
            <button
              type="button"
              className="ew-btn ew-btn-primary"
              disabled={submitting}
              onClick={() => {
                setSubmitting(true);
                void signIn().catch((err: unknown) => {
                  setLocalError(err instanceof Error ? err.message : 'OIDC sign-in failed');
                  setSubmitting(false);
                });
              }}
            >
              {submitting ? 'Redirecting…' : 'Sign in with OIDC'}
            </button>
          </div>
        ) : (
          <form onSubmit={(e) => void handleBearerSubmit(e)}>
            <p className="ew-kv-label" style={{ marginBottom: '12px' }}>
              Isolated development/qualification mode (<code>session_bearer</code>). Paste a synthetic signed{' '}
              <code>at+jwt</code> access token. It is kept in memory only and cleared on sign-out or reload.
            </p>
            <div className="ew-field" style={{ marginBottom: '12px' }}>
              <label htmlFor="ew-bearer-token">Bearer access token (JWT)</label>
              <textarea
                id="ew-bearer-token"
                className="ew-textarea ew-mono"
                rows={4}
                value={bearerInput}
                onChange={(e) => setBearerInput(e.target.value)}
                placeholder="eyJhbGciOiJSUzI1NiIsInR5cCI6ImF0K2p3dCJ9..."
                autoComplete="off"
                spellCheck={false}
                required
              />
            </div>
            <button type="submit" className="ew-btn ew-btn-primary" disabled={submitting}>
              {submitting ? 'Validating…' : 'Start session'}
            </button>
          </form>
        )}
      </div>
    </main>
  );
}
