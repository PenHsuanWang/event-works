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
});
