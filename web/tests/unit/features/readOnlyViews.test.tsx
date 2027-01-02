import { act, fireEvent, render, screen, waitFor } from '@testing-library/react';
import { QueryClientProvider } from '@tanstack/react-query';
import { http, HttpResponse } from 'msw';
import { setupServer } from 'msw/node';
import { MemoryRouter } from 'react-router';
import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import { createPortalQueryClient } from '../../../src/app/queryClient';
import { AppRoutes } from '../../../src/app/router';
import { AuthProvider } from '../../../src/auth/AuthContext';
import type { AuthProviderAdapter } from '../../../src/auth/types';
import { validatePairedDateRange } from '../../../src/features/shared/dateRange';

const server = setupServer();
beforeAll(() => server.listen({ onUnhandledRequest: 'error' }));
afterEach(() => server.resetHandlers());
afterAll(() => server.close());

function makeFixedAdapter(subject = 'ops-user'): AuthProviderAdapter {
  return {
    mode: 'session_bearer',
    async init() {
      return {
        sessionKey: `https://idp.test|${subject}|1`,
        principal: { issuer: 'https://idp.test', subject, roles: ['ops'], scopes: [] },
      };
    },
    async getAccessToken() {
      return 'synthetic.at.jwt';
    },
    async signIn() {
      return null;
    },
    async signOut() {},
  };
}

describe('WP-03 read-only operations views (unit/MSW)', () => {
  it('validates paired 31-day date range rules strictly', () => {
    expect(validatePairedDateRange('', '').valid).toBe(true);
    expect(validatePairedDateRange('2027-01-01T00:00:00Z', '').valid).toBe(false);
    expect(validatePairedDateRange('2027-01-01T00:00:00Z', '2027-03-01T00:00:00Z').valid).toBe(false);
    expect(validatePairedDateRange('2027-01-01T00:00:00Z', '2027-01-10T00:00:00Z').valid).toBe(true);
  });

  it('renders OverviewPage scoped metrics and handles Runtime 403 without logging out', async () => {
    server.use(
      http.get('http://localhost/api/v1/overview', () =>
        HttpResponse.json({
          observed_at: '2027-01-02T03:00:00Z',
          window_seconds: 3600,
          global_scope: false,
          scoped_pipelines: ['default-transform'],
          accepted: 12,
          processed: 11,
          completed: 10,
          processing_failed: 1,
          publication_failed: 0,
          processing_retries: 0,
          publication_retries: 0,
          backlog_processing: 1,
          backlog_publication: 0,
          oldest_pending_processing_seconds: 4.5,
          oldest_pending_publication_seconds: null,
        }),
      ),
      http.get('http://localhost/api/v1/runtime/status', () =>
        HttpResponse.json(
          { code: 'FORBIDDEN', message: 'operation not permitted', correlation_id: 'corr_rt_403' },
          { status: 403 },
        ),
      ),
    );

    const queryClient = createPortalQueryClient();
    render(
      <QueryClientProvider client={queryClient}>
        <AuthProvider
          config={{ auth_mode: 'session_bearer', environment_label: 'unit-test' }}
          adapterOverride={makeFixedAdapter('scoped-ops')}
          apiBaseUrl="http://localhost"
        >
          <MemoryRouter initialEntries={['/overview']}>
            <AppRoutes config={{ auth_mode: 'session_bearer', environment_label: 'unit-test' }} />
          </MemoryRouter>
        </AuthProvider>
      </QueryClientProvider>,
    );

    await waitFor(() => expect(screen.getByText('PIPELINE SCOPED')).toBeInTheDocument());
    expect(screen.getByText('default-transform')).toBeInTheDocument();
    expect(screen.queryByText('Global Capacity Counters')).not.toBeInTheDocument();

    // Navigate to Runtime Health -> 403 banner shown without logging out
    await act(async () => {
      fireEvent.click(screen.getByRole('link', { name: 'Runtime Health' }));
    });
    await waitFor(() => expect(screen.getByRole('alert')).toHaveTextContent('FORBIDDEN'));
    expect(screen.getByRole('alert')).toHaveTextContent('corr_rt_403');
    expect(screen.getByTestId('active-principal')).toHaveTextContent('scoped-ops');
  });

  it('validates one-sided date filters on JobsListPage before issuing API request', async () => {
    let calls = 0;
    server.use(
      http.get('http://localhost/api/v1/jobs', () => {
        calls += 1;
        return HttpResponse.json({ items: [], next_cursor: null });
      }),
    );

    const queryClient = createPortalQueryClient();
    render(
      <QueryClientProvider client={queryClient}>
        <AuthProvider
          config={{ auth_mode: 'session_bearer' }}
          adapterOverride={makeFixedAdapter('alice')}
          apiBaseUrl="http://localhost"
        >
          <MemoryRouter initialEntries={['/jobs']}>
            <AppRoutes config={{ auth_mode: 'session_bearer' }} />
          </MemoryRouter>
        </AuthProvider>
      </QueryClientProvider>,
    );

    await waitFor(() => expect(calls).toBe(1));
    fireEvent.change(screen.getByLabelText('Created From (UTC RFC3339)'), {
      target: { value: '2027-01-01T00:00:00Z' },
    });
    fireEvent.click(screen.getByRole('button', { name: 'Apply filters' }));

    expect(screen.getByRole('alert')).toHaveTextContent(/Both Created From and Created To/);
    expect(calls).toBe(1);
  });
});
