import { useQueryClient } from '@tanstack/react-query';
import { Navigate, Route, Routes } from 'react-router';
import { useAuth } from '../auth/AuthContext';
import type { PortalRuntimeConfig } from '../config/runtimeConfig';
import { OidcCallbackPage } from '../features/auth/OidcCallbackPage';
import { SignInPage } from '../features/auth/SignInPage';
import { JobDetailPage } from '../features/jobs/JobDetailPage';
import { JobsListPage } from '../features/jobs/JobsListPage';
import { OverviewPage } from '../features/overview/OverviewPage';
import { PipelinesPage } from '../features/pipelines/PipelinesPage';
import { PublicationDetailPage } from '../features/publications/PublicationDetailPage';
import { PublicationsListPage } from '../features/publications/PublicationsListPage';
import { RetryControl } from '../features/retry/RetryControl';
import { RuntimeStatusPage } from '../features/runtime/RuntimeStatusPage';
import { AppShell } from './AppShell';

export function AppRoutes({ config }: { config: PortalRuntimeConfig }) {
  const { initializing, session, signOut } = useAuth();
  const queryClient = useQueryClient();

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
          <Route
            path="/jobs/:jobId"
            element={
              <JobDetailPage
                renderRetryControl={(job) => (
                  <RetryControl
                    phase="PROCESSING"
                    targetId={job.job_id}
                    expectedGeneration={job.processing_generation ?? 1}
                    eligible={job.status === 'PROCESSING_FAILED'}
                    onRefreshSnapshot={() => {
                      void queryClient.invalidateQueries({ queryKey: [session.sessionKey, 'jobs'] });
                    }}
                  />
                )}
              />
            }
          />
          <Route path="/publications" element={<PublicationsListPage />} />
          <Route path="/publications/:eventId" element={<PublicationDetailPage />} />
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
