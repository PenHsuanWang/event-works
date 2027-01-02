import { useEffect, useState } from 'react';
import { useNavigate } from 'react-router';
import { useAuth } from '../../auth/AuthContext';
import { ErrorBanner } from '../../ui';

export function OidcCallbackPage() {
  const { completeOidcCallback, session } = useAuth();
  const navigate = useNavigate();
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    if (session) {
      void navigate('/overview', { replace: true });
      return;
    }
    let active = true;
    completeOidcCallback()
      .then(() => {
        if (active) {
          void navigate('/overview', { replace: true });
        }
      })
      .catch((err: unknown) => {
        if (active) {
          setError(err instanceof Error ? err.message : 'OIDC callback exchange failed');
        }
      });
    return () => {
      active = false;
    };
  }, [completeOidcCallback, navigate, session]);

  if (error) {
    return (
      <main className="ew-main" style={{ maxWidth: '560px', margin: '48px auto' }}>
        <ErrorBanner
          title="Sign-in callback failed"
          message={error}
          action={
            <button type="button" className="ew-btn" onClick={() => void navigate('/', { replace: true })}>
              Return to sign in
            </button>
          }
        />
      </main>
    );
  }

  return (
    <main className="ew-main" role="status" aria-live="polite">
      <p>Completing sign-in…</p>
    </main>
  );
}
