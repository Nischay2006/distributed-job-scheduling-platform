import {
  DlqEntry,
  Job,
  JobStatus,
  PaginatedDlqResponse,
  PaginatedJobsResponse,
  ScheduleType,
} from '../types/api';
import { apiRequest } from './client';

export interface CreateJobPayload {
  jobType: string;
  payload: Record<string, unknown>;
  scheduleType: Exclude<ScheduleType, 'RECURRING'>;
  scheduledAt?: string;
  priority?: number;
  maxAttempts?: number;
  timeoutSeconds?: number;
  idempotencyKey?: string;
}

export function listJobs(params: {
  page?: number;
  limit?: number;
  status?: JobStatus | '';
  jobType?: string;
}): Promise<PaginatedJobsResponse> {
  const query = new URLSearchParams();
  if (params.page) query.set('page', String(params.page));
  if (params.limit) query.set('limit', String(params.limit));
  if (params.status) query.set('status', params.status);
  if (params.jobType?.trim()) query.set('jobType', params.jobType.trim());
  const qs = query.toString();
  return apiRequest<PaginatedJobsResponse>(`/jobs${qs ? `?${qs}` : ''}`);
}

export function getJob(id: string): Promise<{ job: Job }> {
  return apiRequest<{ job: Job }>(`/jobs/${encodeURIComponent(id)}`);
}

export function createJob(
  input: CreateJobPayload,
): Promise<{ job: Job; idempotentReplay: boolean }> {
  return apiRequest<{ job: Job; idempotentReplay: boolean }>('/jobs', {
    method: 'POST',
    body: input,
  });
}

export function cancelJob(
  id: string,
): Promise<{ job: Job; cooperativeCancellation: boolean }> {
  return apiRequest<{ job: Job; cooperativeCancellation: boolean }>(
    `/jobs/${encodeURIComponent(id)}/cancel`,
    { method: 'POST' },
  );
}

export function listDlqEntries(params: {
  page?: number;
  limit?: number;
  includeReplayed?: boolean;
}): Promise<PaginatedDlqResponse> {
  const query = new URLSearchParams();
  if (params.page) query.set('page', String(params.page));
  if (params.limit) query.set('limit', String(params.limit));
  if (params.includeReplayed) query.set('includeReplayed', 'true');
  const qs = query.toString();
  return apiRequest<PaginatedDlqResponse>(`/dlq${qs ? `?${qs}` : ''}`);
}

export function replayDlqJob(
  jobId: string,
  options: { additionalAttempts?: number; idempotencyKey?: string } = {},
): Promise<{ job: Job; dlqEntry: DlqEntry | null; idempotentReplay: boolean }> {
  return apiRequest(`/jobs/${encodeURIComponent(jobId)}/replay`, {
    method: 'POST',
    body: options,
  });
}

export function checkApiHealth(): Promise<{
  status: string;
  service: string;
  timestamp: string;
}> {
  return apiRequest('/health', { auth: false });
}
