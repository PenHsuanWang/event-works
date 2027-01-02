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
import { validateRetryReason } from '../../../src/features/retry/RetryControl';

const server = setupServer();
beforeAll(() => server.listen({ onUnhandledRequest: 'error' }));
afterEach(() => server.resetHandlers());
afterAll(() => server.close());

function makeAdapter(): AuthProviderAdapter {
  return {
    mode: 'session_bearer',
    async init() {
      return {
        sessionKey: 'https://idp.test|global-ops|1',
        principal: { issuer: 'https://idp.test', subject: 'global-ops', roles: ['global-ops'], scopes: [] },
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

describe('WP-05 Publications views and audited retry controls (unit/MSW)', () => {
  it('validates retry reason length and control characters', () => {
    expect(validateRetryReason('   ').valid).toBe(false);
    expect(validateRetryReason('bad\nnewline').valid).toBe(false);
    expect(validateRetryReason('a'.repeat(257)).valid).toBe(false);
    expect(validateRetryReason('Broker recovered after maintenance').valid).toBe(true);
  });

  it('submits audited publication retry with expected_generation and displays non-optimistic 202 audit receipt', async () => {
    let seenBody: unknown = null;
    server.use(
      http.get('http://localhost/api/v1/publications/evt_fail_01', () =>
        HttpResponse.json({
          event_id: 'evt_fail_01',
          job_id: 'job_fail_01',
          pipeline: 'default-transform',
          status: 'FAILED',
          topic: 'eventworks.test.ci.v1',
          partition_key_present: true,
          attempts: 5,
          generation: 1,
          generation_attempt: 5,
          max_attempts: 5,
          failure_code: 'KAFKA_BROKER_UNAVAILABLE',
          failure_retryable: true,
          created_at: '2027-01-02T00:00:00Z',
          updated_at: '2027-01-02T00:01:00Z',
        }),
      ),
      http.post('http://localhost/api/v1/publications/evt_fail_01/retry', async ({ request }) => {
        seenBody = await request.json();
        return HttpResponse.json(
          {
            job_id: 'job_fail_01',
            event_id: 'evt_fail_01',
            phase: 'PUBLICATION',
            accepted_transition: 'PUBLISH_RETRYING',
            status: 'PUBLISH_RETRYING',
            previous_generation: 1,
            new_generation: 2,
            audit_id: 'aud_0123456789abcdef',
            observed_at: '2027-01-02T00:02:00Z',
          },
          { status: 202 },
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
          <MemoryRouter initialEntries={['/publications/evt_fail_01']}>
            <AppRoutes config={{ auth_mode: 'session_bearer' }} />
          </MemoryRouter>
        </AuthProvider>
      </QueryClientProvider>,
    );

    await waitFor(() => expect(screen.getByRole('button', { name: 'Retry publication' })).toBeInTheDocument());
    fireEvent.click(screen.getByRole('button', { name: 'Retry publication' }));

    fireEvent.change(screen.getByLabelText(/Operator reason/), {
      target: { value: 'Broker recovered' },
    });
    fireEvent.click(screen.getByRole('button', { name: 'Confirm retry publication' }));

    await waitFor(() => expect(screen.getByText(/aud_0123456789abcdef/)).toBeInTheDocument());
    expect(screen.getByText(/not yet completed/i)).toBeInTheDocument();
    expect(seenBody).toEqual({ reason: 'Broker recovered', expected_generation: 1 });
  });

  it('handles 409 STALE_GENERATION on processing retry and refreshes authoritative snapshot', async () => {
    let jobGetCalls = 0;
    server.use(
      http.get('http://localhost/api/v1/jobs/job_pfail_01', () => {
        jobGetCalls += 1;
        return HttpResponse.json({
          job_id: 'job_pfail_01',
          status: 'PROCESSING_FAILED',
          status_url: '/api/v1/jobs/job_pfail_01',
          pipeline: 'default-transform',
          revision: '1',
          processing_attempts: 3,
          publication_attempts: 0,
          processing_generation: jobGetCalls === 1 ? 1 : 2,
          publication_generation: 1,
          failure_code: 'PROCESSOR_TRANSIENT',
        });
      }),
      http.get('http://localhost/api/v1/publications', () =>
        HttpResponse.json({ items: [], next_cursor: null }),
      ),
      http.get('http://localhost/api/v1/jobs/job_pfail_01/events', () =>
        HttpResponse.json({ items: [], next_cursor: null }),
      ),
      http.post('http://localhost/api/v1/jobs/job_pfail_01/retry', () =>
        HttpResponse.json(
          {
            code: 'STALE_GENERATION',
            message: 'expected generation does not match current failed generation',
            correlation_id: 'corr_409_gen',
          },
          { status: 409 },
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
          <MemoryRouter initialEntries={['/jobs/job_pfail_01']}>
            <AppRoutes config={{ auth_mode: 'session_bearer' }} />
          </MemoryRouter>
        </AuthProvider>
      </QueryClientProvider>,
    );

    await waitFor(() => expect(screen.getByRole('button', { name: 'Retry processing' })).toBeInTheDocument());
    fireEvent.click(screen.getByRole('button', { name: 'Retry processing' }));
    fireEvent.change(screen.getByLabelText(/Operator reason/), { target: { value: 'Retry attempt' } });
    fireEvent.click(screen.getByRole('button', { name: 'Confirm retry processing' }));

    await waitFor(() => expect(screen.getByRole('alert')).toHaveTextContent('STALE_GENERATION'));
    expect(screen.getByRole('alert')).toHaveTextContent('corr_409_gen');
    await waitFor(() => expect(jobGetCalls).toBeGreaterThanOrEqual(2));
  });
});
