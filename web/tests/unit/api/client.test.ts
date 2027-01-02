import { http, HttpResponse } from 'msw';
import { setupServer } from 'msw/node';
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import { OperationsApiClient } from '../../../src/api/client';
import { isApiError } from '../../../src/api/errors';

const server = setupServer();

beforeAll(() => server.listen({ onUnhandledRequest: 'error' }));
afterEach(() => server.resetHandlers());
afterAll(() => server.close());

describe('OperationsApiClient', () => {
  it('attaches Bearer token and maps canonical error responses including Retry-After and correlation_id', async () => {
    let seenAuth: string | null = null;
    server.use(
      http.get('http://localhost/api/v1/jobs', ({ request }) => {
        seenAuth = request.headers.get('authorization');
        return HttpResponse.json(
          {
            code: 'CAPACITY_EXCEEDED',
            message: 'admission capacity exceeded',
            correlation_id: 'corr_test_429',
          },
          { status: 429, headers: { 'Retry-After': '12' } },
        );
      }),
    );

    const client = new OperationsApiClient({
      baseUrl: 'http://localhost',
      getAccessToken: async () => 'synthetic.jwt.token',
    });

    await expect(client.listJobs()).rejects.toSatisfy((err: unknown) => {
      expect(isApiError(err)).toBe(true);
      if (isApiError(err)) {
        expect(err.status).toBe(429);
        expect(err.code).toBe('CAPACITY_EXCEEDED');
        expect(err.correlationId).toBe('corr_test_429');
        expect(err.retryAfterSeconds).toBe(12);
        expect(err.retryable).toBe(false);
      }
      return true;
    });
    expect(seenAuth).toBe('Bearer synthetic.jwt.token');
  });

  it('triggers onUnauthorized callback on HTTP 401', async () => {
    const onUnauthorized = vi.fn();
    server.use(
      http.get('http://localhost/api/v1/overview', () =>
        HttpResponse.json(
          { code: 'UNAUTHENTICATED', message: 'authentication required', correlation_id: 'corr_401' },
          { status: 401 },
        ),
      ),
    );
    const client = new OperationsApiClient({
      baseUrl: 'http://localhost',
      getAccessToken: async () => 'expired.jwt.token',
      onUnauthorized,
    });

    await expect(client.getOverview('1h')).rejects.toThrow(/authentication required/);
    expect(onUnauthorized).toHaveBeenCalledTimes(1);
  });

  it('marks non-JSON 404 responses (Foundation mode) accurately', async () => {
    server.use(
      http.get('http://localhost/api/v1/overview', () => new HttpResponse('404 page not found\n', { status: 404 })),
    );
    const client = new OperationsApiClient({
      baseUrl: 'http://localhost',
      getAccessToken: async () => 'tok',
    });

    await expect(client.getOverview('1h')).rejects.toSatisfy((err: unknown) => {
      expect(isApiError(err)).toBe(true);
      if (isApiError(err)) {
        expect(err.status).toBe(404);
        expect(err.rawNotFoundNonJson).toBe(true);
      }
      return true;
    });
  });

  it('preserves 9007199254740993 in getJobInput without JSON.parse corruption', async () => {
    server.use(
      http.get('http://localhost/api/v1/jobs/job_big/input', () =>
        new HttpResponse(
          '{"job_id":"job_big","pipeline":"default-transform","revision":"1","status":"COMPLETED","data":{"entity_id":"e1","value":9007199254740993},"recorded_at":"2027-01-02T00:00:00Z"}',
          { status: 200, headers: { 'Content-Type': 'application/json' } },
        ),
      ),
    );
    const client = new OperationsApiClient({
      baseUrl: 'http://localhost',
      getAccessToken: async () => 'tok',
    });

    const payload = await client.getJobInput('job_big');
    expect(payload.rawDataJson).toContain('9007199254740993');
    expect(payload.formattedDataJson).toContain('9007199254740993');
  });
});
