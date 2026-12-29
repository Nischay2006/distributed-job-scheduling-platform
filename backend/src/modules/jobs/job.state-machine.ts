import { JobStatus } from '@prisma/client';

/**
 * Pure domain state machine for a single job execution occurrence.
 * Mirrors Section 9 of docs/requirements.md so API, future Scheduler (Day 4),
 * and future Workers (Day 4-5) share one authoritative transition table.
 */
export const ALLOWED_JOB_TRANSITIONS: Readonly<Record<JobStatus, readonly JobStatus[]>> = {
  [JobStatus.CREATED]: [JobStatus.SCHEDULED, JobStatus.CANCELLED],
  [JobStatus.SCHEDULED]: [JobStatus.QUEUED, JobStatus.CANCELLED],
  [JobStatus.QUEUED]: [JobStatus.RUNNING, JobStatus.CANCELLED, JobStatus.FAILED],
  [JobStatus.RUNNING]: [
    JobStatus.COMPLETED,
    JobStatus.RETRYING,
    JobStatus.FAILED,
    JobStatus.DEAD_LETTERED,
    JobStatus.CANCELLED,
  ],
  [JobStatus.RETRYING]: [JobStatus.SCHEDULED, JobStatus.QUEUED, JobStatus.CANCELLED],
  [JobStatus.FAILED]: [JobStatus.RETRYING, JobStatus.DEAD_LETTERED, JobStatus.SCHEDULED],
  [JobStatus.DEAD_LETTERED]: [JobStatus.SCHEDULED],
  [JobStatus.COMPLETED]: [],
  [JobStatus.CANCELLED]: [],
};

export const DIRECTLY_CANCELLABLE_STATUSES: readonly JobStatus[] = [
  JobStatus.CREATED,
  JobStatus.SCHEDULED,
  JobStatus.QUEUED,
  JobStatus.RETRYING,
];

export const TERMINAL_JOB_STATUSES: readonly JobStatus[] = [
  JobStatus.COMPLETED,
  JobStatus.CANCELLED,
];

export function canTransition(from: JobStatus, to: JobStatus): boolean {
  return ALLOWED_JOB_TRANSITIONS[from].includes(to);
}

export function isDirectlyCancellable(status: JobStatus): boolean {
  return DIRECTLY_CANCELLABLE_STATUSES.includes(status);
}

export function isTerminalStatus(status: JobStatus): boolean {
  return TERMINAL_JOB_STATUSES.includes(status);
}
