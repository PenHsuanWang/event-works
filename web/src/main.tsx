import { StrictMode, useEffect, useState } from 'react';
import { createRoot } from 'react-dom/client';
import { BrowserRouter } from 'react-router';
import { QueryClientProvider } from '@tanstack/react-query';
import './ui/tokens.css';
import './ui/base.css';
import { createPortalQueryClient } from './app/queryClient';
import { AppRoutes } from './app/router';
import { AuthProvider } from './auth/AuthContext';
import { loadPortalRuntimeConfig, type PortalRuntimeConfig } from './config/runtimeConfig';
import { ErrorBanner } from './ui';

const queryClient = createPortalQueryClient();

export function BootstrapApp() {
  const [config, setConfig] = useState<PortalRuntimeConfig | null>(null);
  const [configError, setConfigError] = useState<string | null>(null);

  useEffect(() => {
    const controller = new AbortController();
    loadPortalRuntimeConfig(controller.signal)
      .then((cfg) => setConfig(cfg))
      .catch((err: unknown) => {
        if (err instanceof DOMException && err.name === 'AbortError') {
          return;
        }
        setConfigError(err instanceof Error ? err.message : 'Unable to load portal runtime configuration');
      });
    return () => controller.abort();
  }, []);

  if (configError) {
    return (
      <main className="ew-main">
        <ErrorBanner
          title="Portal configuration unavailable"
          message={configError}
          code="PORTAL_CONFIG_ERROR"
        />
      </main>
    );
  }

  if (!config) {
    return (
      <main className="ew-main" role="status" aria-live="polite">
        <p>Loading EventWorks Operations Portal…</p>
      </main>
    );
  }

  return (
    <QueryClientProvider client={queryClient}>
      <AuthProvider config={config}>
        <BrowserRouter>
          <AppRoutes config={config} />
        </BrowserRouter>
      </AuthProvider>
    </QueryClientProvider>
  );
}

const rootEl = document.getElementById('root');
if (rootEl) {
  createRoot(rootEl).render(
    <StrictMode>
      <BootstrapApp />
    </StrictMode>,
  );
}
