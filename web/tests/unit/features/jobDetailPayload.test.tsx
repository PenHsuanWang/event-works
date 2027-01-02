import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import { QueryClientProvider } from '@tanstack/react-query';
import { http, HttpResponse } from 'msw';
import { setupServer } from 'msw/node';
import { MemoryRouter } from 'react-router';
import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import { createPortalQueryClient } from '../../../src/app/queryClient';
import { AppRoutes } from '../../../src/app/router';
import { AuthProvider } from '../../../src/auth/AuthContext';
import type { AuthProviderAdapter } from '../../../src/auth/types';

const server = setupServer();
beforeAll(() => server.listen({ onUnhandledRequest: 'error' }));
afterEach(() => server.resetHandlers());
afterAll(() => server.close());

function makeAdapter(subject = 'alice'): AuthProviderAdapter {
  return {
    mode: 'session_bearer',
    async init() {
      return {
        sessionKey: `https://idp.test|${subject}|1`,
        principal: { issuer: 'https://idp.test', subject, roles: ['submitter'], scopes: [] },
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

describe('WP-04 Job detail, timeline, and lossless payload viewer (unit/MSW)', () => {
  it('renders lossless 9007199254740993 input, 410 purged result, and timeline redaction badges', async () => {
    let inputFetchCount = 0;
    server.use(
      http.get('http://localhost/api/v1/jobs/job_123', () =>
        HttpResponse.json({
          job_id: 'job_123',
          status: 'COMPLETED',
          status_url: '/api/v1/jobs/job_123',
          pipeline: 'default-transform',
          revision: '1',
          correlation_id: 'corr_123',
          created_at: '2027-01-02T00:00:00Z',
          updated_at: '2027-01-02T00:00:05Z',
          processing_attempts: 1,
          publication_attempts: 1,
          processing_generation: 1,
          publication_generation: 1,
          failure_code: null,
        }),
      ),
      http.get('http://localhost/api/v1/publications', () =>
        HttpResponse.json({ items: [], next_cursor: null }),
      ),
      http.get('http://localhost/api/v1/jobs/job_123/events', () =>
        HttpResponse.json({
          items: [
            {
              seq_id: 1,
              transition: 'PROCESS_RETRYING',
              actor: 'operator',
              actor_redacted: true,
              reason: '',
              reason_redacted: true,
              audit_id: 'aud_0001',
              generation: 2,
              attempt: 1,
              fence: 1,
              at: '2027-01-02T00:00:02Z',
            },
          ],
          next_cursor: null,
        }),
      ),
      http.get('http://localhost/api/v1/jobs/job_123/input', () => {
        inputFetchCount += 1;
        return new HttpResponse(
          '{"job_id":"job_123","pipeline":"default-transform","revision":"1","status":"COMPLETED","data":{"entity_id":"e1","value":9007199254740993},"recorded_at":"2027-01-02T00:00:00Z"}',
          { status: 200, headers: { 'Content-Type': 'application/json' } },
        );
      }),
      http.get('http://localhost/api/v1/jobs/job_123/result', () =>
        HttpResponse.json(
          { code: 'PAYLOAD_PURGED', message: 'authorized payload has been purged', correlation_id: 'corr_410' },
          { status: 410 },
        ),
      ),
    );

    const queryClient = createPortalQueryClient();
    render(
      <QueryClientProvider client={queryClient}>
        <AuthProvider
          config={{ auth_mode: 'session_bearer' }}
          adapterOverride={makeAdapter()}
          apiBaseUrl="http://localhost"
        >
          <MemoryRouter initialEntries={['/jobs/job_123']}>
            <AppRoutes config={{ auth_mode: 'session_bearer' }} />
          </MemoryRouter>
        </AuthProvider>
      </QueryClientProvider>,
    );

    await waitFor(() => expect(screen.getByText('COMPLETED')).toBeInTheDocument());
    // Input payload must NOT be auto-fetched before user clicks Load.
    expect(inputFetchCount).toBe(0);
    // Timeline redaction badges visible.
    await waitFor(() => expect(screen.getByText('REDACTED')).toBeInTheDocument());
    expect(screen.getByText('REASON REDACTED')).toBeInTheDocument();

    // Load input payload on explicit action and verify lossless 64-bit integer.
    fireEvent.click(screen.getByRole('button', { name: 'Load input payload' }));
    await waitFor(() => expect(screen.getByText(/9007199254740993/)).toBeInTheDocument());
    expect(screen.queryByText(/9007199254740992/)).not.toBeInTheDocument();

    // Switch to Result tab -> load -> verify 410 PAYLOAD_PURGED retention banner.
    fireEvent.click(screen.getByRole('tab', { name: 'Processed Result' }));
    fireEvent.click(screen.getByRole('button', { name: 'Load processed result' }));
    await waitFor(() => expect(screen.getByRole('alert')).toHaveTextContent('PAYLOAD_PURGED'));
    expect(screen.getByRole('alert')).toHaveTextContent('corr_410');
  });

  it('shows non-disclosing 404 state for inaccessible or absent job', async () => {
    server.use(
      http.get('http://localhost/api/v1/jobs/job_missing', () =>
        HttpResponse.json(
          { code: 'NOT_FOUND', message: 'resource not found', correlation_id: 'corr_404' },
          { status: 404 },
        ),
      ),
      http.get('http://localhost/api/v1/publications', () =>
        HttpResponse.json({ items: [], next_cursor: null }),
      ),
    );

    const queryClient = createPortalQueryClient();
    render(
      <QueryClientProvider client={queryClient}>
        <AuthProvider
          config={{ auth_mode: 'session_bearer' }}
          adapterOverride={makeAdapter()}
          apiBaseUrl="http://localhost"
        >
          <MemoryRouter initialEntries={['/jobs/job_missing']}>
            <AppRoutes config={{ auth_mode: 'session_bearer' }} />
          </MemoryRouter>
        </AuthProvider>
      </QueryClientProvider>,
    );

    await waitFor(() => expect(screen.getByRole('alert')).toHaveTextContent('Not found or inaccessible'));
    expect(screen.getByRole('alert')).toHaveTextContent('corr_404');
  });

  it('F02: recovers processed result via explicit reload after 409 RESULT_NOT_READY without auto-retries or duplicate concurrent requests', async () => {
    let resultAttempts = 0;
    let releaseSecondFetch: (() => void) | null = null;

    server.use(
      http.get('http://localhost/api/v1/jobs/job_409', () =>
        HttpResponse.json({
          job_id: 'job_409',
          status: 'PROCESSING',
          status_url: '/api/v1/jobs/job_409',
          pipeline: 'default-transform',
          revision: '1',
          correlation_id: 'corr_409_job',
          created_at: '2027-01-02T00:00:00Z',
          updated_at: '2027-01-02T00:00:01Z',
          processing_attempts: 1,
          publication_attempts: 0,
          processing_generation: 1,
          publication_generation: 1,
          failure_code: null,
        }),
      ),
      http.get('http://localhost/api/v1/publications', () =>
        HttpResponse.json({ items: [], next_cursor: null }),
      ),
      http.get('http://localhost/api/v1/jobs/job_409/events', () =>
        HttpResponse.json({ items: [], next_cursor: null }),
      ),
      http.get('http://localhost/api/v1/jobs/job_409/result', async () => {
        resultAttempts += 1;
        if (resultAttempts === 1) {
          return HttpResponse.json(
            { code: 'RESULT_NOT_READY', message: 'result not committed yet', correlation_id: 'corr_not_ready' },
            { status: 409 },
          );
        }
        await new Promise<void>((resolve) => {
          releaseSecondFetch = resolve;
        });
        return new HttpResponse(
          '{"job_id":"job_409","pipeline":"default-transform","revision":"1","status":"COMPLETED","data":{"entity_id":"e409","value":9007199254740995},"recorded_at":"2027-01-02T00:00:09Z","processor_id":"transform","processor_version":"1.0.0"}',
          { status: 200, headers: { 'Content-Type': 'application/json' } },
        );
      }),
    );

    const queryClient = createPortalQueryClient();
    render(
      <QueryClientProvider client={queryClient}>
        <AuthProvider
          config={{ auth_mode: 'session_bearer' }}
          adapterOverride={makeAdapter()}
          apiBaseUrl="http://localhost"
        >
          <MemoryRouter initialEntries={['/jobs/job_409']}>
            <AppRoutes config={{ auth_mode: 'session_bearer' }} />
          </MemoryRouter>
        </AuthProvider>
      </QueryClientProvider>,
    );

    await waitFor(() => expect(screen.getByText('PROCESSING')).toBeInTheDocument());
    fireEvent.click(screen.getByRole('tab', { name: 'Processed Result' }));
    fireEvent.click(screen.getByRole('button', { name: 'Load processed result' }));

    await waitFor(() => expect(screen.getByRole('alert')).toHaveTextContent('RESULT_NOT_READY'));
    expect(resultAttempts).toBe(1);

    const reloadBtn = screen.getByRole('button', { name: 'Reload processed result' });
    expect(reloadBtn).toBeEnabled();

    // Click reload twice rapidly; disabled state must prevent duplicate concurrent fetch.
    fireEvent.click(reloadBtn);
    await waitFor(() => expect(screen.getByRole('button', { name: 'Reloading processed result…' })).toBeDisabled());
    fireEvent.click(screen.getByRole('button', { name: 'Reloading processed result…' }));
    expect(resultAttempts).toBe(2);

    releaseSecondFetch!();
    await waitFor(() => expect(screen.getByText(/9007199254740995/)).toBeInTheDocument());
    expect(screen.queryByRole('alert')).not.toBeInTheDocument();
  });

  it('R02: purges previously cached payload and hides stale bytes when reload returns 410 or 403', async () => {
    let inputCalls = 0;
    server.use(
      http.get('http://localhost/api/v1/jobs/job_purge', () =>
        HttpResponse.json({
          job_id: 'job_purge',
          status: 'COMPLETED',
          status_url: '/api/v1/jobs/job_purge',
          pipeline: 'default-transform',
          revision: '1',
          correlation_id: 'corr_p',
          created_at: '2027-01-02T00:00:00Z',
          updated_at: '2027-01-02T00:00:05Z',
          processing_attempts: 1,
          publication_attempts: 1,
          processing_generation: 1,
          publication_generation: 1,
          failure_code: null,
        }),
      ),
      http.get('http://localhost/api/v1/publications', () =>
        HttpResponse.json({ items: [], next_cursor: null }),
      ),
      http.get('http://localhost/api/v1/jobs/job_purge/events', () =>
        HttpResponse.json({ items: [], next_cursor: null }),
      ),
      http.get('http://localhost/api/v1/jobs/job_purge/input', () => {
        inputCalls += 1;
        if (inputCalls === 1) {
          return new HttpResponse(
            '{"job_id":"job_purge","pipeline":"default-transform","revision":"1","status":"COMPLETED","data":{"entity_id":"stale-secret-before-purge","value":123},"recorded_at":"2027-01-02T00:00:00Z"}',
            { status: 200, headers: { 'Content-Type': 'application/json' } },
          );
        }
        return HttpResponse.json(
          { code: 'PAYLOAD_PURGED', message: 'purged by retention', correlation_id: 'corr_purged_now' },
          { status: 410 },
        );
      }),
    );

    const queryClient = createPortalQueryClient();
    render(
      <QueryClientProvider client={queryClient}>
        <AuthProvider
          config={{ auth_mode: 'session_bearer' }}
          adapterOverride={makeAdapter()}
          apiBaseUrl="http://localhost"
        >
          <MemoryRouter initialEntries={['/jobs/job_purge']}>
            <AppRoutes config={{ auth_mode: 'session_bearer' }} />
          </MemoryRouter>
        </AuthProvider>
      </QueryClientProvider>,
    );

    await waitFor(() => expect(screen.getByText('COMPLETED')).toBeInTheDocument());
    fireEvent.click(screen.getByRole('button', { name: 'Load input payload' }));
    await waitFor(() => expect(screen.getByText(/stale-secret-before-purge/)).toBeInTheDocument());

    // Reload -> backend returns 410 PAYLOAD_PURGED -> stale bytes must disappear from DOM and cache!
    fireEvent.click(screen.getByRole('button', { name: 'Reload input payload' }));
    await waitFor(() => expect(screen.getByRole('alert')).toHaveTextContent('PAYLOAD_PURGED'));
    expect(screen.queryByText(/stale-secret-before-purge/)).not.toBeInTheDocument();
    expect(queryClient.getQueryData(['https://idp.test|alice|1', 'jobs', 'input', 'job_purge'])).toBeUndefined();
  });
});
