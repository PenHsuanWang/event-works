import { useQuery, useQueryClient } from '@tanstack/react-query';
import { useAuth } from '../auth/AuthContext';
import { isApiError } from './errors';
import type { JobListParams, JobState, PageParams, PublicationListParams } from './types';

export const POLL_INTERVALS = {
  overviewMs: 15_000,
  runtimeMs: 15_000,
  listPage1Ms: 15_000,
  activeJobDetailMs: 5_000,
  pipelinesMs: 60_000,
} as const;

export function isActiveJobState(status: JobState | undefined): boolean {
  return (
    status === 'ACCEPTED' ||
    status === 'PROCESSING' ||
    status === 'PROCESS_RETRYING' ||
    status === 'PUBLISH_PENDING' ||
    status === 'PUBLISH_RETRYING'
  );
}

export const queryKeys = {
  overview: (sessionKey: string, windowDuration: string) =>
    [sessionKey, 'overview', windowDuration] as const,
  pipelines: (sessionKey: string, params: PageParams) =>
    [sessionKey, 'pipelines', params] as const,
  jobsList: (sessionKey: string, params: JobListParams) =>
    [sessionKey, 'jobs', 'list', params] as const,
  jobDetail: (sessionKey: string, jobId: string) =>
    [sessionKey, 'jobs', 'detail', jobId] as const,
  jobEvents: (sessionKey: string, jobId: string, params: PageParams) =>
    [sessionKey, 'jobs', 'events', jobId, params] as const,
  jobInput: (sessionKey: string, jobId: string) =>
    [sessionKey, 'jobs', 'input', jobId] as const,
  jobResult: (sessionKey: string, jobId: string) =>
    [sessionKey, 'jobs', 'result', jobId] as const,
  publicationsList: (sessionKey: string, params: PublicationListParams) =>
    [sessionKey, 'publications', 'list', params] as const,
  publicationDetail: (sessionKey: string, eventId: string) =>
    [sessionKey, 'publications', 'detail', eventId] as const,
  runtimeStatus: (sessionKey: string) =>
    [sessionKey, 'runtime', 'status'] as const,
};

export function useOverviewQuery(windowDuration: string) {
  const { apiClient, session } = useAuth();
  const sessionKey = session?.sessionKey ?? 'anonymous';
  return useQuery({
    queryKey: queryKeys.overview(sessionKey, windowDuration),
    queryFn: ({ signal }) => apiClient.getOverview(windowDuration, signal),
    enabled: Boolean(session),
    refetchInterval: POLL_INTERVALS.overviewMs,
    refetchIntervalInBackground: false,
  });
}

export function usePipelinesQuery(params: PageParams) {
  const { apiClient, session } = useAuth();
  const sessionKey = session?.sessionKey ?? 'anonymous';
  return useQuery({
    queryKey: queryKeys.pipelines(sessionKey, params),
    queryFn: ({ signal }) => apiClient.listPipelines(params, signal),
    enabled: Boolean(session),
    refetchInterval: params.cursor ? false : POLL_INTERVALS.pipelinesMs,
    refetchIntervalInBackground: false,
  });
}

export function useJobsListQuery(params: JobListParams) {
  const { apiClient, session } = useAuth();
  const sessionKey = session?.sessionKey ?? 'anonymous';
  return useQuery({
    queryKey: queryKeys.jobsList(sessionKey, params),
    queryFn: ({ signal }) => apiClient.listJobs(params, signal),
    enabled: Boolean(session),
    refetchInterval: params.cursor ? false : POLL_INTERVALS.listPage1Ms,
    refetchIntervalInBackground: false,
  });
}

export function useJobDetailQuery(jobId: string) {
  const { apiClient, session } = useAuth();
  const sessionKey = session?.sessionKey ?? 'anonymous';
  return useQuery({
    queryKey: queryKeys.jobDetail(sessionKey, jobId),
    queryFn: ({ signal }) => apiClient.getJob(jobId, signal),
    enabled: Boolean(session) && jobId.trim() !== '',
    refetchInterval: (query) =>
      isActiveJobState(query.state.data?.status) ? POLL_INTERVALS.activeJobDetailMs : false,
    refetchIntervalInBackground: false,
  });
}

export function useJobEventsQuery(jobId: string, params: PageParams, pollActive: boolean) {
  const { apiClient, session } = useAuth();
  const sessionKey = session?.sessionKey ?? 'anonymous';
  return useQuery({
    queryKey: queryKeys.jobEvents(sessionKey, jobId, params),
    queryFn: ({ signal }) => apiClient.listJobEvents(jobId, params, signal),
    enabled: Boolean(session) && jobId.trim() !== '',
    refetchInterval: pollActive && !params.cursor ? POLL_INTERVALS.activeJobDetailMs : false,
    refetchIntervalInBackground: false,
  });
}

export function useJobInputQuery(jobId: string, enabled: boolean) {
  const { apiClient, session } = useAuth();
  const queryClient = useQueryClient();
  const sessionKey = session?.sessionKey ?? 'anonymous';
  const key = queryKeys.jobInput(sessionKey, jobId);
  return useQuery({
    queryKey: key,
    queryFn: async ({ signal }) => {
      try {
        return await apiClient.getJobInput(jobId, signal);
      } catch (err) {
        if (isApiError(err) && (err.status === 403 || err.status === 404 || err.status === 410)) {
          queryClient.getQueryCache().find({ queryKey: key, exact: true })?.setState({
            data: undefined,
            dataUpdatedAt: 0,
          });
        }
        throw err;
      }
    },
    enabled: Boolean(session) && enabled && jobId.trim() !== '',
    retry: false,
    staleTime: Infinity,
    refetchInterval: false,
    refetchOnWindowFocus: false,
    refetchOnReconnect: false,
    refetchOnMount: false,
  });
}

export function useJobResultQuery(jobId: string, enabled: boolean) {
  const { apiClient, session } = useAuth();
  const queryClient = useQueryClient();
  const sessionKey = session?.sessionKey ?? 'anonymous';
  const key = queryKeys.jobResult(sessionKey, jobId);
  return useQuery({
    queryKey: key,
    queryFn: async ({ signal }) => {
      try {
        return await apiClient.getJobResult(jobId, signal);
      } catch (err) {
        if (isApiError(err) && (err.status === 403 || err.status === 404 || err.status === 410)) {
          queryClient.getQueryCache().find({ queryKey: key, exact: true })?.setState({
            data: undefined,
            dataUpdatedAt: 0,
          });
        }
        throw err;
      }
    },
    enabled: Boolean(session) && enabled && jobId.trim() !== '',
    retry: false,
    staleTime: Infinity,
    refetchInterval: false,
    refetchOnWindowFocus: false,
    refetchOnReconnect: false,
    refetchOnMount: false,
  });
}

export function usePublicationsListQuery(params: PublicationListParams) {
  const { apiClient, session } = useAuth();
  const sessionKey = session?.sessionKey ?? 'anonymous';
  return useQuery({
    queryKey: queryKeys.publicationsList(sessionKey, params),
    queryFn: ({ signal }) => apiClient.listPublications(params, signal),
    enabled: Boolean(session),
    refetchInterval: params.cursor ? false : POLL_INTERVALS.listPage1Ms,
    refetchIntervalInBackground: false,
  });
}

export function usePublicationDetailQuery(eventId: string) {
  const { apiClient, session } = useAuth();
  const sessionKey = session?.sessionKey ?? 'anonymous';
  return useQuery({
    queryKey: queryKeys.publicationDetail(sessionKey, eventId),
    queryFn: ({ signal }) => apiClient.getPublication(eventId, signal),
    enabled: Boolean(session) && eventId.trim() !== '',
    refetchInterval: (query) => {
      const st = query.state.data?.status;
      return st === 'PENDING' || st === 'SENDING' || st === 'RETRYING'
        ? POLL_INTERVALS.activeJobDetailMs
        : false;
    },
    refetchIntervalInBackground: false,
  });
}

export function useRuntimeStatusQuery() {
  const { apiClient, session } = useAuth();
  const sessionKey = session?.sessionKey ?? 'anonymous';
  return useQuery({
    queryKey: queryKeys.runtimeStatus(sessionKey),
    queryFn: ({ signal }) => apiClient.getRuntimeStatus(signal),
    enabled: Boolean(session),
    refetchInterval: POLL_INTERVALS.runtimeMs,
    refetchIntervalInBackground: false,
  });
}
