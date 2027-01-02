import { buildApiErrorFromBody } from './errors';
import { parseLosslessPayloadResponse } from './rawJson';
import type {
  JobListParams,
  JobPageResponse,
  JobResponse,
  LosslessPayloadResponse,
  OverviewResponse,
  PageParams,
  PipelinePageResponse,
  PublicationListParams,
  PublicationPageResponse,
  PublicationResponse,
  RetryRequest,
  RetryResponse,
  RuntimeStatusResponse,
  TimelinePageResponse,
} from './types';

export interface OperationsClientOptions {
  baseUrl?: string;
  timeoutMs?: number;
  getAccessToken: () => Promise<string | null>;
  onUnauthorized?: () => void;
}

const DEFAULT_TIMEOUT_MS = 15_000;

function combineSignals(timeoutMs: number, externalSignal?: AbortSignal): {
  signal: AbortSignal;
  cleanup: () => void;
} {
  const controller = new AbortController();
  const timer = window.setTimeout(() => {
    controller.abort(new DOMException('Request timed out', 'TimeoutError'));
  }, timeoutMs);

  const onExternalAbort = () => {
    controller.abort(externalSignal?.reason);
  };
  if (externalSignal) {
    if (externalSignal.aborted) {
      controller.abort(externalSignal.reason);
    } else {
      externalSignal.addEventListener('abort', onExternalAbort, { once: true });
    }
  }

  return {
    signal: controller.signal,
    cleanup: () => {
      window.clearTimeout(timer);
      if (externalSignal) {
        externalSignal.removeEventListener('abort', onExternalAbort);
      }
    },
  };
}

function buildQuery(params: Record<string, string | number | undefined>): string {
  const sp = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) {
    if (v !== undefined && v !== '') {
      sp.set(k, String(v));
    }
  }
  const qs = sp.toString();
  return qs ? `?${qs}` : '';
}

export class OperationsApiClient {
  private readonly baseUrl: string;
  private readonly timeoutMs: number;
  private readonly getAccessToken: () => Promise<string | null>;
  private readonly onUnauthorized?: () => void;

  constructor(opts: OperationsClientOptions) {
    this.baseUrl = (opts.baseUrl ?? '').replace(/\/+$/, '');
    this.timeoutMs = opts.timeoutMs ?? DEFAULT_TIMEOUT_MS;
    this.getAccessToken = opts.getAccessToken;
    this.onUnauthorized = opts.onUnauthorized;
  }

  private async requestText(
    method: 'GET' | 'POST',
    path: string,
    opts?: { body?: unknown; signal?: AbortSignal; requireAuth?: boolean },
  ): Promise<string> {
    const requireAuth = opts?.requireAuth ?? true;
    const headers: Record<string, string> = {
      Accept: 'application/json',
    };
    if (requireAuth) {
      const token = await this.getAccessToken();
      if (token) {
        headers['Authorization'] = `Bearer ${token}`;
      }
    }
    let bodyStr: string | undefined;
    if (opts?.body !== undefined) {
      headers['Content-Type'] = 'application/json';
      bodyStr = JSON.stringify(opts.body);
    }

    const { signal, cleanup } = combineSignals(this.timeoutMs, opts?.signal);
    try {
      const resp = await fetch(`${this.baseUrl}${path}`, {
        method,
        headers,
        body: bodyStr,
        cache: 'no-store',
        credentials: 'omit',
        signal,
      });
      const text = await resp.text();
      if (!resp.ok) {
        const apiErr = buildApiErrorFromBody(resp.status, text, resp.headers.get('Retry-After'));
        if (resp.status === 401 && this.onUnauthorized) {
          this.onUnauthorized();
        }
        throw apiErr;
      }
      return text;
    } finally {
      cleanup();
    }
  }

  private async requestJson<T>(
    method: 'GET' | 'POST',
    path: string,
    opts?: { body?: unknown; signal?: AbortSignal; requireAuth?: boolean },
  ): Promise<T> {
    const text = await this.requestText(method, path, opts);
    return JSON.parse(text) as T;
  }

  // Unauthenticated Foundation probes
  getHealth(signal?: AbortSignal): Promise<{ status: string }> {
    return this.requestJson<{ status: string }>('GET', '/healthz', { signal, requireAuth: false });
  }

  getReadiness(signal?: AbortSignal): Promise<{ status: string }> {
    return this.requestJson<{ status: string }>('GET', '/readyz', { signal, requireAuth: false });
  }

  // 12 Authenticated Operations Portal Endpoints (api/openapi.yaml v0.3.0)
  getOverview(windowDuration: string, signal?: AbortSignal): Promise<OverviewResponse> {
    const qs = buildQuery({ window: windowDuration });
    return this.requestJson<OverviewResponse>('GET', `/api/v1/overview${qs}`, { signal });
  }

  listPipelines(params: PageParams = {}, signal?: AbortSignal): Promise<PipelinePageResponse> {
    const qs = buildQuery({ limit: params.limit, cursor: params.cursor });
    return this.requestJson<PipelinePageResponse>('GET', `/api/v1/pipelines${qs}`, { signal });
  }

  listJobs(params: JobListParams = {}, signal?: AbortSignal): Promise<JobPageResponse> {
    const qs = buildQuery({
      limit: params.limit,
      cursor: params.cursor,
      status: params.status,
      pipeline: params.pipeline,
      created_from: params.created_from,
      created_to: params.created_to,
    });
    return this.requestJson<JobPageResponse>('GET', `/api/v1/jobs${qs}`, { signal });
  }

  getJob(jobId: string, signal?: AbortSignal): Promise<JobResponse> {
    return this.requestJson<JobResponse>('GET', `/api/v1/jobs/${encodeURIComponent(jobId)}`, { signal });
  }

  async getJobInput(jobId: string, signal?: AbortSignal): Promise<LosslessPayloadResponse> {
    const text = await this.requestText('GET', `/api/v1/jobs/${encodeURIComponent(jobId)}/input`, { signal });
    return parseLosslessPayloadResponse(text);
  }

  async getJobResult(jobId: string, signal?: AbortSignal): Promise<LosslessPayloadResponse> {
    const text = await this.requestText('GET', `/api/v1/jobs/${encodeURIComponent(jobId)}/result`, { signal });
    return parseLosslessPayloadResponse(text);
  }

  listJobEvents(jobId: string, params: PageParams = {}, signal?: AbortSignal): Promise<TimelinePageResponse> {
    const qs = buildQuery({ limit: params.limit, cursor: params.cursor });
    return this.requestJson<TimelinePageResponse>(
      'GET',
      `/api/v1/jobs/${encodeURIComponent(jobId)}/events${qs}`,
      { signal },
    );
  }

  retryJobProcessing(jobId: string, req: RetryRequest, signal?: AbortSignal): Promise<RetryResponse> {
    return this.requestJson<RetryResponse>(
      'POST',
      `/api/v1/jobs/${encodeURIComponent(jobId)}/retry`,
      { body: req, signal },
    );
  }

  listPublications(params: PublicationListParams = {}, signal?: AbortSignal): Promise<PublicationPageResponse> {
    const qs = buildQuery({
      limit: params.limit,
      cursor: params.cursor,
      state: params.state,
      job_id: params.job_id,
      pipeline: params.pipeline,
      created_from: params.created_from,
      created_to: params.created_to,
    });
    return this.requestJson<PublicationPageResponse>('GET', `/api/v1/publications${qs}`, { signal });
  }

  getPublication(eventId: string, signal?: AbortSignal): Promise<PublicationResponse> {
    return this.requestJson<PublicationResponse>(
      'GET',
      `/api/v1/publications/${encodeURIComponent(eventId)}`,
      { signal },
    );
  }

  retryPublication(eventId: string, req: RetryRequest, signal?: AbortSignal): Promise<RetryResponse> {
    return this.requestJson<RetryResponse>(
      'POST',
      `/api/v1/publications/${encodeURIComponent(eventId)}/retry`,
      { body: req, signal },
    );
  }

  getRuntimeStatus(signal?: AbortSignal): Promise<RuntimeStatusResponse> {
    return this.requestJson<RuntimeStatusResponse>('GET', '/api/v1/runtime/status', { signal });
  }
}
