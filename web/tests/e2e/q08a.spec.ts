import AxeBuilder from '@axe-core/playwright';
import { expect, test, type Page } from '@playwright/test';

interface E2EFixtureEnv {
  baseUrl: string;
  foundationBaseUrl: string;
  oidcBaseUrl: string;
  oidcIdpUrl: string;
  globalOpsToken: string;
  scopedOpsToken: string;
  aliceToken: string;
  bobToken: string;
  completedJobId: string;
  failedJobId: string;
  purgedJobId: string;
}

function readFixtureEnv(): E2EFixtureEnv {
  const required = (k: string): string => {
    const v = process.env[k];
    if (!v) {
      throw new Error(`Missing required E2E env var ${k}`);
    }
    return v;
  };
  return {
    baseUrl: required('EW_E2E_BASE_URL'),
    foundationBaseUrl: required('EW_E2E_FOUNDATION_BASE_URL'),
    oidcBaseUrl: required('EW_E2E_OIDC_BASE_URL'),
    oidcIdpUrl: required('EW_E2E_OIDC_IDP_URL'),
    globalOpsToken: required('EW_E2E_TOKEN_GLOBAL_OPS'),
    scopedOpsToken: required('EW_E2E_TOKEN_SCOPED_OPS'),
    aliceToken: required('EW_E2E_TOKEN_ALICE'),
    bobToken: required('EW_E2E_TOKEN_BOB'),
    completedJobId: required('EW_E2E_JOB_COMPLETED_ID'),
    failedJobId: required('EW_E2E_JOB_FAILED_ID'),
    purgedJobId: required('EW_E2E_JOB_PURGED_ID'),
  };
}

async function signInWithBearer(page: Page, baseUrl: string, token: string, expectedSubject: string) {
  await page.goto(baseUrl);
  await page.getByLabel('Bearer access token (JWT)').fill(token);
  await page.getByRole('button', { name: 'Start session' }).click();
  await expect(page.getByTestId('active-principal')).toHaveText(expectedSubject);
}

async function assertZeroCriticalA11yViolations(page: Page) {
  const results = await new AxeBuilder({ page }).analyze();
  const severe = results.violations.filter((v) => v.impact === 'critical' || v.impact === 'serious');
  expect(severe, `Axe severe violations: ${JSON.stringify(severe.map((v) => v.id))}`).toEqual([]);
}

test.describe('Q-08A Real-Backend Operations Portal E2E (PostgreSQL 16.13 + Kafka 3.9.0 + built web/dist)', () => {
  test('Q-08A-01/03/07/09: global-ops views real Overview, Pipelines, Publications, Runtime health with zero a11y/CSP errors', async ({
    page,
  }) => {
    const env = readFixtureEnv();
    const pageErrors: string[] = [];
    page.on('pageerror', (err) => pageErrors.push(err.message));

    await signInWithBearer(page, env.baseUrl, env.globalOpsToken, 'global-ops');

    // Overview
    await expect(page.getByRole('heading', { name: 'Operations Overview' })).toBeVisible();
    await expect(page.getByText('GLOBAL SCOPE')).toBeVisible();
    await expect(page.getByText('Global Capacity Counters')).toBeVisible();
    await assertZeroCriticalA11yViolations(page);

    // Pipelines (read-only)
    await page.getByRole('link', { name: 'Pipelines' }).click();
    await expect(page.getByRole('heading', { name: 'Pipelines' })).toBeVisible();
    await expect(page.getByText('transform-e2e')).toBeVisible();
    await assertZeroCriticalA11yViolations(page);

    // Publications (real Kafka ACK receipt)
    await page.getByRole('link', { name: 'Publications' }).click();
    await expect(page.getByRole('heading', { name: 'Publications' })).toBeVisible();
    await expect(
      page.getByRole('table', { name: 'Authorized publications' }).getByText('ACKED').first(),
    ).toBeVisible();
    await assertZeroCriticalA11yViolations(page);

    // Runtime & Dependency Health (real PG + Kafka up)
    await page.getByRole('link', { name: 'Runtime Health' }).click();
    await expect(page.getByRole('heading', { name: 'Runtime & Dependency Health' })).toBeVisible();
    await expect(page.getByText('READY')).toBeVisible();
    await expect(page.getByText('postgresql')).toBeVisible();
    await expect(page.getByText('kafka')).toBeVisible();
    await assertZeroCriticalA11yViolations(page);

    // Verify zero tokens persisted in browser storage
    const storageCounts = await page.evaluate(() => ({
      local: window.localStorage.length,
      session: window.sessionStorage.length,
    }));
    expect(storageCounts).toEqual({ local: 0, session: 0 });
    expect(pageErrors).toEqual([]);
  });

  test('Q-08A-02/04: lossless 9007199254740993 payload fidelity, 410 purged tombstone, and filter/empty states', async ({
    page,
  }) => {
    const env = readFixtureEnv();
    await signInWithBearer(page, env.baseUrl, env.globalOpsToken, 'global-ops');

    // Jobs list & empty filter state
    await page.getByRole('link', { name: 'Jobs' }).click();
    await expect(page.getByRole('link', { name: env.completedJobId })).toBeVisible();

    await page.getByLabel('Pipeline').fill('nonexistent-pipeline-e2e');
    await page.getByRole('button', { name: 'Apply filters' }).click();
    await expect(page.getByText(/No jobs match/)).toBeVisible();
    await page.getByRole('button', { name: 'Clear' }).click();
    await expect(page.getByRole('link', { name: env.completedJobId })).toBeVisible();

    // Open completed job -> verify exact 9007199254740993 precision in Input AND Result
    await page.getByRole('link', { name: env.completedJobId }).click();
    await expect(page.getByRole('heading', { name: env.completedJobId })).toBeVisible();
    await expect(page.getByText('COMPLETED').first()).toBeVisible();

    await page.getByRole('button', { name: 'Load input payload' }).click();
    await expect(page.getByLabel('Retained Input Payload JSON payload')).toContainText('9007199254740993');
    await expect(page.getByLabel('Retained Input Payload JSON payload')).not.toContainText('9007199254740992');

    await page.getByRole('tab', { name: 'Processed Result' }).click();
    await page.getByRole('button', { name: 'Load processed result' }).click();
    await expect(page.getByLabel('Retained Processed Result JSON payload')).toContainText('9007199254740993');
    await assertZeroCriticalA11yViolations(page);

    // Navigate via SPA link to purged tombstone job -> HTTP 410 PAYLOAD_PURGED
    await page.getByRole('link', { name: '← Back to Jobs' }).click();
    await page.getByRole('link', { name: env.purgedJobId }).click();
    await expect(page.getByRole('heading', { name: env.purgedJobId })).toBeVisible();
    await page.getByRole('button', { name: 'Load input payload' }).click();
    await expect(page.getByRole('alert')).toContainText('PAYLOAD_PURGED');
  });

  test('Q-08A-05 / F02: 409 RESULT_NOT_READY recovers via explicit reload after audited processing retry completes', async ({
    page,
  }) => {
    const env = readFixtureEnv();
    // Sign in directly at target job URL (preserves in-memory token without reload)
    await signInWithBearer(
      page,
      `${env.baseUrl}/jobs/${encodeURIComponent(env.failedJobId)}`,
      env.globalOpsToken,
      'global-ops',
    );
    await expect(page.getByText('PROCESSING_FAILED').first()).toBeVisible();

    // F02: attempt to load result while job is PROCESSING_FAILED -> real backend returns 409 RESULT_NOT_READY
    await page.getByRole('tab', { name: 'Processed Result' }).click();
    await page.getByRole('button', { name: 'Load processed result' }).click();
    await expect(page.getByRole('alert')).toContainText('RESULT_NOT_READY');
    await expect(page.getByRole('button', { name: 'Reload processed result' })).toBeEnabled();

    // Trigger audited processing retry -> real worker + Kafka completes the job
    await page.getByRole('button', { name: 'Retry processing' }).click();
    await expect(page.getByRole('dialog')).toBeVisible();
    await page.getByLabel(/Operator reason/).fill('Q-08A real backend audited processing retry');
    await page.getByRole('button', { name: 'Confirm retry processing' }).click();

    await expect(page.getByText(/Audited retry accepted \(HTTP 202/)).toBeVisible();
    await expect(page.getByText(/audit_id=aud_/)).toBeVisible();
    await expect(page.getByText(/transition=PROCESS_RETRYING/)).toBeVisible();

    // Wait for real backend job authoritative status (not historical timeline rows) to reach COMPLETED
    const metadataCard = page.locator('.ew-card', { hasText: 'Authoritative Job Metadata' });
    await expect(async () => {
      await page.getByRole('button', { name: 'Refresh', exact: true }).click();
      await expect(metadataCard.getByText('COMPLETED', { exact: true })).toBeVisible({ timeout: 2000 });
    }).toPass({ timeout: 20_000, intervals: [1000] });

    // F02: explicit Reload processed result now recovers 200 OK payload verbatim
    await page.getByRole('button', { name: 'Reload processed result' }).click();
    await expect(page.getByLabel('Retained Processed Result JSON payload')).toContainText('ent-e2e-3');
  });

  test('Q-08A-01/04/06: authorization isolation (403 payload, 403 runtime, 404 cross-principal) and session switch cache purge', async ({
    page,
  }) => {
    const env = readFixtureEnv();

    // 1. scoped-ops: Overview without global capacity, 403 on Runtime without logout
    await signInWithBearer(page, env.baseUrl, env.scopedOpsToken, 'scoped-ops');
    await expect(page.getByText('PIPELINE SCOPED')).toBeVisible();
    await expect(page.getByText('Global Capacity Counters')).toHaveCount(0);
    await page.getByRole('link', { name: 'Runtime Health' }).click();
    await expect(page.getByRole('alert')).toContainText('FORBIDDEN');
    await expect(page.getByTestId('active-principal')).toHaveText('scoped-ops');

    // Sign out -> cache purged -> sign in as alice at her own job URL (no jobs:read:payload)
    await page.getByRole('button', { name: 'Sign out' }).click();
    await expect(page.getByRole('button', { name: 'Start session' })).toBeVisible();

    await signInWithBearer(
      page,
      `${env.baseUrl}/jobs/${encodeURIComponent(env.completedJobId)}`,
      env.aliceToken,
      'alice',
    );
    await expect(page.getByText('COMPLETED').first()).toBeVisible();
    await page.getByRole('button', { name: 'Load input payload' }).click();
    await expect(page.getByRole('alert')).toContainText('FORBIDDEN');

    // Sign out -> sign in as bob at alice's job URL -> non-disclosing 404
    await page.getByRole('button', { name: 'Sign out' }).click();
    await signInWithBearer(
      page,
      `${env.baseUrl}/jobs/${encodeURIComponent(env.completedJobId)}`,
      env.bobToken,
      'bob',
    );
    await expect(page.getByRole('alert')).toContainText('Not found or inaccessible');
    await expect(page.getByRole('alert')).toContainText('NOT_FOUND');
  });

  test('Q-08A-08: default Foundation health-only backend returns 404 on /api/v1/* and never falls back to SPA HTML', async ({
    page,
    request,
  }) => {
    const env = readFixtureEnv();
    const healthResp = await request.get(`${env.foundationBaseUrl}/healthz`);
    expect(healthResp.status()).toBe(200);
    const readyResp = await request.get(`${env.foundationBaseUrl}/readyz`);
    expect(readyResp.status()).toBe(200);
    const apiResp = await request.get(`${env.foundationBaseUrl}/api/v1/overview`);
    expect(apiResp.status()).toBe(404);
    expect(await apiResp.text()).not.toContain('<!doctype html>');

    await signInWithBearer(page, env.foundationBaseUrl, env.globalOpsToken, 'global-ops');
    await expect(page.getByRole('alert')).toContainText('Foundation health-only mode');
  });

  test('Q-08A-OIDC / F01 / R01 / R03: full-page OIDC Authorization Code + PKCE redirect, single code exchange, state cleanup, replay rejection, and session isolation', async ({
    page,
    request,
  }) => {
    const env = readFixtureEnv();
    const pageErrors: string[] = [];
    page.on('pageerror', (err) => pageErrors.push(err.message));

    const statsBefore = (await (await request.get(`${env.oidcIdpUrl}/_test/stats`)).json()) as {
      tokenExchangeCount: number;
    };

    // Configure controlled IdP to issue global-ops access_token on next redirect
    await request.post(`${env.oidcIdpUrl}/_test/next-subject`, {
      data: { subject: 'global-ops', roles: ['global-ops'] },
    });

    await page.goto(env.oidcBaseUrl);
    await page.getByRole('button', { name: 'Sign in with OIDC' }).click();

    // Full-page redirect to IdP /authorize -> back to /auth/callback -> /overview
    await expect(page.getByTestId('active-principal')).toHaveText('global-ops');
    await expect(page.getByRole('heading', { name: 'Operations Overview' })).toBeVisible();
    await expect(page.getByText('GLOBAL SCOPE')).toBeVisible();
    await expect(page.getByText('Global Capacity Counters')).toBeVisible();

    // Verify exact single token exchange (no duplicate code exchange under StrictMode)
    const statsAfterFirst = (await (await request.get(`${env.oidcIdpUrl}/_test/stats`)).json()) as {
      tokenExchangeCount: number;
    };
    expect(statsAfterFirst.tokenExchangeCount - statsBefore.tokenExchangeCount).toBe(1);

    // Verify transaction state is cleared after callback and ZERO tokens exist in localStorage/sessionStorage
    const storageAfterLogin = await page.evaluate(() => ({
      local: window.localStorage.length,
      session: window.sessionStorage.length,
    }));
    expect(storageAfterLogin).toEqual({ local: 0, session: 0 });

    // Sign out and verify invalid/replayed callback state is rejected without extra token exchange
    await page.getByRole('button', { name: 'Sign out' }).click();
    await expect(page.getByRole('button', { name: 'Sign in with OIDC' })).toBeVisible();

    await page.goto(`${env.oidcBaseUrl}/auth/callback?code=replayed_code&state=invalid_state`);
    await expect(page.getByRole('alert')).toContainText('Sign-in callback failed');
    const statsAfterReplay = (await (await request.get(`${env.oidcIdpUrl}/_test/stats`)).json()) as {
      tokenExchangeCount: number;
    };
    expect(statsAfterReplay.tokenExchangeCount).toBe(statsAfterFirst.tokenExchangeCount);

    // Second OIDC redirect login as scoped-ops -> verifies full session cache isolation
    await request.post(`${env.oidcIdpUrl}/_test/next-subject`, {
      data: { subject: 'scoped-ops', roles: ['scoped-ops'] },
    });
    await page.getByRole('button', { name: 'Return to sign in' }).click();
    await page.getByRole('button', { name: 'Sign in with OIDC' }).click();
    await expect(page.getByTestId('active-principal')).toHaveText('scoped-ops');
    await expect(page.getByText('PIPELINE SCOPED')).toBeVisible();
    await expect(page.getByText('Global Capacity Counters')).toHaveCount(0);

    const storageAfterSecond = await page.evaluate(() => ({
      local: window.localStorage.length,
      session: window.sessionStorage.length,
    }));
    expect(storageAfterSecond).toEqual({ local: 0, session: 0 });
    expect(pageErrors).toEqual([]);
  });
});
