import { JobStatus } from '../types/api';

const STATUS_CLASS: Record<JobStatus, string> = {
  CREATED: 'badge-neutral',
  SCHEDULED: 'badge-info',
  QUEUED: 'badge-info',
  RUNNING: 'badge-warning',
  RETRYING: 'badge-warning',
  COMPLETED: 'badge-success',
  FAILED: 'badge-danger',
  CANCELLED: 'badge-neutral',
  DEAD_LETTERED: 'badge-danger',
};

export function StatusBadge({ status }: { status: JobStatus }) {
  return <span className={`badge ${STATUS_CLASS[status]}`}>{status}</span>;
}
