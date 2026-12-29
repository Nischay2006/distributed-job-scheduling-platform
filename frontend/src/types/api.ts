export type UserRole = 'USER' | 'ADMIN';

export type JobStatus =
  | 'CREATED'
  | 'SCHEDULED'
  | 'QUEUED'
  | 'RUNNING'
  | 'COMPLETED'
  | 'FAILED'
  | 'RETRYING'
  | 'CANCELLED'
  | 'DEAD_LETTERED';

export type ScheduleType = 'IMMEDIATE' | 'DELAYED' | 'RECURRING';

export type AttemptStatus = 'RUNNING' | 'COMPLETED' | 'FAILED' | 'TIMED_OUT' | 'CANCELLED';

export interface User {
  id: string;
  email: string;
  fullName: string;
  role: UserRole;
  isActive: boolean;
  createdAt: string;
}

export interface JobAttempt {
  id: string;
  jobId: string;
  attemptNumber: number;
  workerId: string | null;
  fencingToken: number;
  status: AttemptStatus;
  startedAt: string;
  finishedAt: string | null;
  durationMs: number | null;
  errorCode: string | null;
  errorMessage: string | null;
  resultSummary: Record<string, unknown> | null;
}

export interface Job {
  id: string;
  userId: string;
  scheduleId: string | null;
  jobType: string;
  payload: Record<string, unknown>;
  status: JobStatus;
  scheduleType: ScheduleType;
  priority: number;
  idempotencyKey: string | null;
  correlationId: string;
  scheduledAt: string;
  nextRunAt: string | null;
  attemptCount: number;
  maxAttempts: number;
  timeoutSeconds: number;
  cancelRequested: boolean;
  lastError: string | null;
  resultSummary: Record<string, unknown> | null;
  completedAt: string | null;
  cancelledAt: string | null;
  createdAt: string;
  updatedAt: string;
  attempts?: JobAttempt[];
}

export interface Pagination {
  page: number;
  limit: number;
  total: number;
  totalPages: number;
}

export interface PaginatedJobsResponse {
  data: Job[];
  pagination: Pagination;
}

export interface AuthResponse {
  token: string;
  user: User;
}

export interface ApiErrorEnvelope {
  error: {
    code: string;
    message: string;
    details?: Array<{ path: string; message: string }>;
    requestId?: string;
  };
}
