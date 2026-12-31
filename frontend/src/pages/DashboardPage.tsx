import { useCallback, useEffect, useState } from 'react';
import { Link } from 'react-router-dom';
import { ApiClientError } from '../api/client';
import { checkApiHealth, listJobs } from '../api/jobs.api';
import { ErrorState } from '../components/ErrorState';
import { LoadingState } from '../components/LoadingState';
import { StatusBadge } from '../components/StatusBadge';
import { useRealtime } from '../context/RealtimeContext';
import { Job, JobStatus } from '../types/api';

const STATUS_OPTIONS: Array<JobStatus | ''> = [
  '',
  'CREATED',
  'SCHEDULED',
  'QUEUED',
  'RUNNING',
  'RETRYING',
  'COMPLETED',
  'FAILED',
  'CANCELLED',
  'DEAD_LETTERED',
];

export function DashboardPage() {
  const { connectionState, subscribeToJobUpdates, subscribeToReconnect } = useRealtime();
  const [jobs, setJobs] = useState<Job[]>([]);
  const [page, setPage] = useState(1);
  const [total, setTotal] = useState(0);
  const [totalPages, setTotalPages] = useState(0);
  const [statusFilter, setStatusFilter] = useState<JobStatus | ''>('');
  const [apiStatus, setApiStatus] = useState<string>('checking...');
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const loadJobs = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const res = await listJobs({ page, limit: 10, status: statusFilter });
      setJobs(res.data);
      setTotal(res.pagination.total);
      setTotalPages(res.pagination.totalPages);
    } catch (err) {
      setError(err instanceof ApiClientError ? err.message : 'Failed to load jobs.');
    } finally {
      setLoading(false);
    }
  }, [page, statusFilter]);

  useEffect(() => {
    void loadJobs();
  }, [loadJobs]);

  useEffect(() => {
    checkApiHealth()
      .then((res) => setApiStatus(res.status))
      .catch(() => setApiStatus('unreachable'));
  }, []);

  // Real-time Socket.IO updates (ephemeral push; PostgreSQL remains authoritative).
  useEffect(() => {
    const unsubscribeUpdates = subscribeToJobUpdates((event) => {
      setJobs((prev) => {
        const exists = prev.some((job) => job.id === event.jobId);
        if (!exists) {
          // A newly created or newly matching job appeared; refresh page 1 quietly.
          if (page === 1 && (!statusFilter || statusFilter === event.status)) {
            void loadJobs();
          }
          return prev;
        }

        const updated = prev.map((job) =>
          job.id === event.jobId
            ? {
                ...job,
                status: event.status,
                attemptCount: event.attemptCount,
                maxAttempts: event.maxAttempts,
                updatedAt: event.timestamp,
              }
            : job,
        );

        return statusFilter ? updated.filter((job) => job.status === statusFilter) : updated;
      });
    });

    const unsubscribeReconnect = subscribeToReconnect(() => {
      void loadJobs();
    });

    return () => {
      unsubscribeUpdates();
      unsubscribeReconnect();
    };
  }, [subscribeToJobUpdates, subscribeToReconnect, loadJobs, page, statusFilter]);

  return (
    <section className="stack">
      <div className="page-header">
        <div>
          <h1>Jobs Dashboard</h1>
          <p className="muted">
            Real-time job lifecycle updates via Socket.IO — PostgreSQL remains the source of truth.
          </p>
        </div>
        <div className="toolbar">
          <Link to="/dlq" className="btn btn-secondary">
            View DLQ
          </Link>
          <Link to="/jobs/new" className="btn btn-primary">
            + New Job
          </Link>
        </div>
      </div>

      <div className="summary-grid">
        <div className="card summary-card">
          <span className="muted">API Health</span>
          <strong>{apiStatus}</strong>
        </div>
        <div className="card summary-card">
          <span className="muted">Live Stream</span>
          <strong>{connectionState}</strong>
        </div>
        <div className="card summary-card">
          <span className="muted">Matching Jobs</span>
          <strong>{total}</strong>
        </div>
        <div className="card summary-card">
          <span className="muted">Current Page</span>
          <strong>
            {page} / {Math.max(totalPages, 1)}
          </strong>
        </div>
      </div>

      <div className="card">
        <div className="toolbar">
          <label className="inline-label">
            Status:
            <select
              value={statusFilter}
              onChange={(e) => {
                setPage(1);
                setStatusFilter(e.target.value as JobStatus | '');
              }}
            >
              {STATUS_OPTIONS.map((status) => (
                <option key={status || 'ALL'} value={status}>
                  {status || 'All statuses'}
                </option>
              ))}
            </select>
          </label>
          <button type="button" className="btn btn-secondary" onClick={() => void loadJobs()}>
            Refresh
          </button>
        </div>

        {loading && <LoadingState message="Loading jobs..." />}
        {!loading && error && <ErrorState message={error} onRetry={() => void loadJobs()} />}
        {!loading && !error && jobs.length === 0 && (
          <div className="state-box">No jobs found yet. Create your first job to get started.</div>
        )}
        {!loading && !error && jobs.length > 0 && (
          <div className="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>Job Type</th>
                  <th>Status</th>
                  <th>Schedule</th>
                  <th>Scheduled For (UTC)</th>
                  <th>Attempts</th>
                  <th>Action</th>
                </tr>
              </thead>
              <tbody>
                {jobs.map((job) => (
                  <tr key={job.id}>
                    <td>
                      <code>{job.jobType}</code>
                    </td>
                    <td>
                      <StatusBadge status={job.status} />
                    </td>
                    <td>{job.scheduleType}</td>
                    <td>{new Date(job.scheduledAt).toISOString()}</td>
                    <td>
                      {job.attemptCount} / {job.maxAttempts}
                    </td>
                    <td>
                      <Link to={`/jobs/${job.id}`}>View</Link>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}

        {totalPages > 1 && (
          <div className="pagination">
            <button
              type="button"
              className="btn btn-secondary"
              disabled={page <= 1}
              onClick={() => setPage((p) => p - 1)}
            >
              Previous
            </button>
            <button
              type="button"
              className="btn btn-secondary"
              disabled={page >= totalPages}
              onClick={() => setPage((p) => p + 1)}
            >
              Next
            </button>
          </div>
        )}
      </div>
    </section>
  );
}
