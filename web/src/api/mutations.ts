import { useMutation, useQueryClient } from '@tanstack/react-query';
import { useAuth } from '../auth/AuthContext';
import type { RetryRequest, RetryResponse } from './types';

export function useRetryJobProcessingMutation(jobId: string) {
  const { apiClient, session } = useAuth();
  const queryClient = useQueryClient();
  const sessionKey = session?.sessionKey ?? 'anonymous';

  return useMutation<RetryResponse, unknown, RetryRequest>({
    mutationFn: (req) => apiClient.retryJobProcessing(jobId, req),
    retry: false,
    onSuccess: () => {
      // Never optimistically mark COMPLETED; invalidate authoritative views so fresh server state loads.
      void queryClient.invalidateQueries({ queryKey: [sessionKey, 'jobs'] });
      void queryClient.invalidateQueries({ queryKey: [sessionKey, 'overview'] });
    },
  });
}

export function useRetryPublicationMutation(eventId: string) {
  const { apiClient, session } = useAuth();
  const queryClient = useQueryClient();
  const sessionKey = session?.sessionKey ?? 'anonymous';

  return useMutation<RetryResponse, unknown, RetryRequest>({
    mutationFn: (req) => apiClient.retryPublication(eventId, req),
    retry: false,
    onSuccess: () => {
      // Never optimistically mark ACKED; invalidate authoritative views so fresh server state loads.
      void queryClient.invalidateQueries({ queryKey: [sessionKey, 'publications'] });
      void queryClient.invalidateQueries({ queryKey: [sessionKey, 'jobs'] });
      void queryClient.invalidateQueries({ queryKey: [sessionKey, 'overview'] });
    },
  });
}
