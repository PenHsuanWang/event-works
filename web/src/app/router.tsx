import { Navigate, Route, Routes } from 'react-router';
import { useAuth } from '../auth/AuthContext';
import type { PortalRuntimeConfig } from '../config/runtimeConfig';
import { OidcCallbackPage } from '../features/auth/OidcCallbackPage';
import { SignInPage } from '../features/auth/SignInPage';
import { JobDetailPage } from '../features/jobs/JobDetailPage';
import { JobsListPage } from '../features/jobs/JobsListPage';
import { OverviewPage } from '../features/overview/OverviewPage';
import { PipelinesPage } from '../features/pipelines/PipelinesPage';
import { RuntimeStatusPage } from '../features/runtime/RuntimeStatusPage';
import { AppShell } from './AppShell';

function PlaceholderView({ title }: { title: string }) {
  return (
    <section>
      <div className="ew-page-header">
        <div>
          <h1 className="ew-page-title">{title}</h1>
        </div>
      </div>
    </section>
  );
}

export function AppRoutes({ config }: { config: PortalRuntimeConfig }) {
  const { initializing, session, signOut } = useAuth();

  if (initializing) {
    return (
      <main className="ew-main" role="status" aria-live="polite">
        <p>Checking session…</p>
      </main>
    );
  }

  return (
    <Routes>
      <Route path="/auth/callback" element={<OidcCallbackPage />} />
      {!session ? (
        <Route path="*" element={<SignInPage environmentLabel={config.environment_label} />} />
      ) : (
        <Route
          element={
            <AppShell
              environmentLabel={config.environment_label}
              topbarRight={
                <>
                  <span className="ew-kv-label ew-mono" data-testid="active-principal">
                    {session.principal.subject}
                  </span>
                  <button type="button" className="ew-btn" onClick={() => void signOut()}>
                    Sign out
                  </button>
                </>
              }
            />
          }
        >
          <Route path="/" element={<Navigate to="/overview" replace />} />
          <Route path="/overview" element={<OverviewPage />} />
          <Route path="/pipelines" element={<PipelinesPage />} />
          <Route path="/jobs" element={<JobsListPage />} />
          <Route path="/jobs/:jobId" element={<JobDetailPage />} />
          <Route path="/publications" element={<PlaceholderView title="Publications" />} />
          <Route path="/publications/:eventId" element={<PlaceholderView title="Publication Detail" />} />
          <Route
            path="/runtime"
            element={<RuntimeStatusPage externalMetricsUrl={config.external_metrics_url} />}
          />
          <Route path="*" element={<Navigate to="/overview" replace />} />
        </Route>
      )}
    </Routes>
  );
}
