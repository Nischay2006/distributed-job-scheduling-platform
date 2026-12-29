import { JobStatus } from '@prisma/client';
import { describe, expect, it } from 'vitest';
import {
  canTransition,
  isDirectlyCancellable,
  isTerminalStatus,
} from '../src/modules/jobs/job.state-machine';

describe('Job state machine', () => {
  it('allows documented lifecycle transitions', () => {
    expect(canTransition(JobStatus.CREATED, JobStatus.SCHEDULED)).toBe(true);
    expect(canTransition(JobStatus.SCHEDULED, JobStatus.QUEUED)).toBe(true);
    expect(canTransition(JobStatus.QUEUED, JobStatus.RUNNING)).toBe(true);
    expect(canTransition(JobStatus.RUNNING, JobStatus.COMPLETED)).toBe(true);
    expect(canTransition(JobStatus.RUNNING, JobStatus.RETRYING)).toBe(true);
    expect(canTransition(JobStatus.RUNNING, JobStatus.DEAD_LETTERED)).toBe(true);
    expect(canTransition(JobStatus.DEAD_LETTERED, JobStatus.SCHEDULED)).toBe(true);
    expect(canTransition(JobStatus.RETRYING, JobStatus.SCHEDULED)).toBe(true);
  });

  it('rejects disallowed or unsafe transitions', () => {
    expect(canTransition(JobStatus.COMPLETED, JobStatus.RUNNING)).toBe(false);
    expect(canTransition(JobStatus.COMPLETED, JobStatus.FAILED)).toBe(false);
    expect(canTransition(JobStatus.CANCELLED, JobStatus.RUNNING)).toBe(false);
    expect(canTransition(JobStatus.CANCELLED, JobStatus.COMPLETED)).toBe(false);
    expect(canTransition(JobStatus.DEAD_LETTERED, JobStatus.RUNNING)).toBe(false);
    expect(canTransition(JobStatus.SCHEDULED, JobStatus.COMPLETED)).toBe(false);
  });

  it('classifies directly cancellable and terminal statuses accurately', () => {
    expect(isDirectlyCancellable(JobStatus.CREATED)).toBe(true);
    expect(isDirectlyCancellable(JobStatus.SCHEDULED)).toBe(true);
    expect(isDirectlyCancellable(JobStatus.QUEUED)).toBe(true);
    expect(isDirectlyCancellable(JobStatus.RETRYING)).toBe(true);
    expect(isDirectlyCancellable(JobStatus.RUNNING)).toBe(false);
    expect(isDirectlyCancellable(JobStatus.COMPLETED)).toBe(false);
    expect(isDirectlyCancellable(JobStatus.DEAD_LETTERED)).toBe(false);

    expect(isTerminalStatus(JobStatus.COMPLETED)).toBe(true);
    expect(isTerminalStatus(JobStatus.CANCELLED)).toBe(true);
    expect(isTerminalStatus(JobStatus.RUNNING)).toBe(false);
    expect(isTerminalStatus(JobStatus.DEAD_LETTERED)).toBe(false);
  });
});
