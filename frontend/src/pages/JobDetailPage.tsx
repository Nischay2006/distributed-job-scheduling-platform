import { useCallback, useEffect, useState } from 'react';
import { Link, useParams } from 'react-router-dom';
import { ApiClientError } from '../api/client';
import { cancelJob, getJob, replayDlqJob } from '../api/jobs.api';
import { ErrorState } from '../components/ErrorState';
import { LoadingState } from '../components/LoadingState';
import { StatusBadge } from '../components/StatusBadge';
import { useRealtime } from '../context/RealtimeContext';
import { Job } from '../types/api';

const CANCELLABLE_STATUSES = new Set(['CREATED', 'SCHEDULED', 'QUEUED', 'RETRYING', 'RUNNING']);

export function JobDetailPage() {
  const { id } = useParams<{ id: string }>();
  const { subscribeToJobUpdates, subscribeToReconnect } = useRealtime();
  const [job, setJob] = useState<Job | null>(null);
  const [loading, setLoading] = useState(true);
  const [cancelling, setCancelling] = useState(false);
  const [replaying, setReplaying] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const loadJob = useCallback(async () => {
    if (!id) return;
    setLoading(true);
    setError(null);
    try {
      const res = await getJob(id);
      setJob(res.job);
    } catch (err) {
      setError(err instanceof ApiClientError ? err.message : 'Failed to load job details.');
    } finally {
      setLoading(false);
    }
  }, [id]);

  useEffect(() => {
    void loadJob();
  }, [loadJob]);

  // Refetch authoritative details from PostgreSQL when Socket.IO reports a change or reconnects.
  useEffect(() => {
    if (!id) return;
    const unsubUpdate = subscribeToJobUpdates((event) => {
      if (event.jobId === id) {
        void loadJob();
      }
    });
    const unsubReconnect = subscribeToReconnect(() => {
      void loadJob();
    });
    return () => {
      unsubUpdate();
      unsubReconnect();
    };
  }, [id, subscribeToJobUpdates, subscribeToReconnect, loadJob]);

  const handleCancel = async () => {
    if (!id) return;
    setCancelling(true);
    setError(null);
    try {
      const res = await cancelJob(id);
      setJob(res.job);
    } catch (err) {
      setError(err instanceof ApiClientError ? err.message : 'Failed to cancel job.');
    } finally {
      setCancelling(false);
    }
  };

  const handleReplay = async () => {
    if (!id) return;
    setReplaying(true);
    setError(null);
    try {
      await replayDlqJob(id, { additionalAttempts: 3 });
      await loadJob();
    } catch (err) {
      setError(err instanceof ApiClientError ? err.message : 'Failed to replay job.');
    } finally {
      setReplaying(false);
    }
  };

  if (loading && !job) return <LoadingState message="Loading job details..." />;
  if (error && !job) return <ErrorState message={error} onRetry={() => void loadJob()} />;
  if (!job) return <ErrorState message="Job not found." />;

  return (
    <section className="stack">
      <div className="page-header">
        <div>
          <h1>
            <code>{job.jobType}</code>
          </h1>
          <p className="muted">ID: {job.id}</p>
        </div>
        <div className="toolbar">
          <Link to="/" className="btn btn-secondary">
            Back
          </Link>
          {job.status === 'DEAD_LETTERED' && (
            <button
              type="button"
              className="btn btn-primary"
              disabled={replaying}
              onClick={() => void handleReplay()}
            >
              {replaying ? 'Replaying...' : 'Replay Job (+3 attempts)'}
            </button>
          )}
          {CANCELLABLE_STATUSES.has(job.status) && (
            <button
              type="button"
              className="btn btn-danger"
              disabled={cancelling}
              onClick={() => void handleCancel()}
            >
              {cancelling ? 'Cancelling...' : 'Cancel Job'}
            </button>
          )}
        </div>
      </div>

      {error && <ErrorState message={error} />}

      <div className="card detail-grid">
        <div>
          <span className="muted">Status</span>
          <div>
            <StatusBadge status={job.status} />
          </div>
        </div>
        <div>
          <span className="muted">Schedule Type</span>
          <div>{job.scheduleType}</div>
        </div>
        <div>
          <span className="muted">Scheduled At (UTC)</span>
          <div>{new Date(job.scheduledAt).toISOString()}</div>
        </div>
        <div>
          <span className="muted">Attempts</span>
          <div>
            {job.attemptCount} / {job.maxAttempts}
          </div>
        </div>
        <div>
          <span className="muted">Correlation ID</span>
          <div>
            <code>{job.correlationId}</code>
          </div>
        </div>
        <div>
          <span className="muted">Idempotency Key</span>
          <div>{job.idempotencyKey ?? '—'}</div>
        </div>
      </div>

      <div className="card">
        <h2>Payload</h2>
        <pre className="code-block">{JSON.stringify(job.payload, null, 2)}</pre>
      </div>

      {job.resultSummary && (
        <div className="card">
          <h2>Result Summary</h2>
          <pre className="code-block">{JSON.stringify(job.resultSummary, null, 2)}</pre>
        </div>
      )}

      {job.lastError && (
        <div className="card">
          <h2>Last Error</h2>
          <ErrorState message={job.lastError} />
        </div>
      )}

      <div className="card">
        <h2>Execution Attempts</h2>
        {!job.attempts || job.attempts.length === 0 ? (
          <p className="muted">No execution attempts recorded yet.</p>
        ) : (
          <div className="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>#</th>
                  <th>Status</th>
                  <th>Worker</th>
                  <th>Started (UTC)</th>
                  <th>Duration (ms)</th>
                  <th>Error</th>
                </tr>
              </thead>
              <tbody>
                {job.attempts.map((attempt) => (
                  <tr key={attempt.id}>
                    <td>{attempt.attemptNumber}</td>
                    <td>{attempt.status}</td>
                    <td>{attempt.workerId ?? '—'}</td>
                    <td>{new Date(attempt.startedAt).toISOString()}</td>
                    <td>{attempt.durationMs ?? '—'}</td>
                    <td>{attempt.errorMessage ?? '—'}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </div>

      {job.dlqEntries && job.dlqEntries.length > 0 && (
        <div className="card">
          <h2>Dead Letter History</h2>
          <div className="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>Quarantined (UTC)</th>
                  <th>Attempt #</th>
                  <th>Error Code</th>
                  <th>Replayed At</th>
                  <th>Replays</th>
                </tr>
              </thead>
              <tbody>
                {job.dlqEntries.map((entry) => (
                  <tr key={entry.id}>
                    <td>{new Date(entry.quarantinedAt).toISOString()}</td>
                    <td>{entry.attemptNumber}</td>
                    <td>
                      <code>{entry.errorCode}</code>
                    </td>
                    <td>{entry.replayedAt ? new Date(entry.replayedAt).toISOString() : '—'}</td>
                    <td>{entry.replayCount}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      )}
    </section>
  );
}
