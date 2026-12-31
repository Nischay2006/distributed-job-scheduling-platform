import { useCallback, useEffect, useState } from 'react';
import { Link } from 'react-router-dom';
import { ApiClientError } from '../api/client';
import { listDlqEntries, replayDlqJob } from '../api/jobs.api';
import { ErrorState } from '../components/ErrorState';
import { LoadingState } from '../components/LoadingState';
import { StatusBadge } from '../components/StatusBadge';
import { useRealtime } from '../context/RealtimeContext';
import { DlqEntry } from '../types/api';

export function DlqPage() {
  const { subscribeToJobUpdates, subscribeToReconnect } = useRealtime();
  const [entries, setEntries] = useState<DlqEntry[]>([]);
  const [includeReplayed, setIncludeReplayed] = useState(false);
  const [loading, setLoading] = useState(true);
  const [replayingId, setReplayingId] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);

  const loadEntries = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const res = await listDlqEntries({ page: 1, limit: 25, includeReplayed });
      setEntries(res.data);
    } catch (err) {
      setError(err instanceof ApiClientError ? err.message : 'Failed to load DLQ entries.');
    } finally {
      setLoading(false);
    }
  }, [includeReplayed]);

  useEffect(() => {
    void loadEntries();
  }, [loadEntries]);

  useEffect(() => {
    const unsubUpdate = subscribeToJobUpdates((event) => {
      if (event.status === 'DEAD_LETTERED' || event.status === 'SCHEDULED') {
        void loadEntries();
      }
    });
    const unsubReconnect = subscribeToReconnect(() => {
      void loadEntries();
    });
    return () => {
      unsubUpdate();
      unsubReconnect();
    };
  }, [subscribeToJobUpdates, subscribeToReconnect, loadEntries]);

  const handleReplay = async (jobId: string) => {
    setReplayingId(jobId);
    setError(null);
    try {
      await replayDlqJob(jobId, { additionalAttempts: 3 });
      await loadEntries();
    } catch (err) {
      setError(err instanceof ApiClientError ? err.message : 'Replay failed.');
    } finally {
      setReplayingId(null);
    }
  };

  return (
    <section className="stack">
      <div className="page-header">
        <div>
          <h1>Dead Letter Queue (DLQ)</h1>
          <p className="muted">
            Inspect permanently failed or retry-exhausted jobs and replay safely (attempt history
            is always preserved).
          </p>
        </div>
        <Link to="/" className="btn btn-secondary">
          Back to Dashboard
        </Link>
      </div>

      <div className="card">
        <div className="toolbar">
          <label className="inline-label">
            <input
              type="checkbox"
              checked={includeReplayed}
              onChange={(e) => setIncludeReplayed(e.target.checked)}
            />
            Show previously replayed entries
          </label>
          <button type="button" className="btn btn-secondary" onClick={() => void loadEntries()}>
            Refresh
          </button>
        </div>

        {loading && <LoadingState message="Loading dead-lettered jobs..." />}
        {!loading && error && <ErrorState message={error} onRetry={() => void loadEntries()} />}
        {!loading && !error && entries.length === 0 && (
          <div className="state-box">No dead-lettered entries found.</div>
        )}
        {!loading && !error && entries.length > 0 && (
          <div className="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>Job Type</th>
                  <th>Job Status</th>
                  <th>Error Code</th>
                  <th>Attempt #</th>
                  <th>Quarantined (UTC)</th>
                  <th>Action</th>
                </tr>
              </thead>
              <tbody>
                {entries.map((entry) => (
                  <tr key={entry.id}>
                    <td>
                      <Link to={`/jobs/${entry.jobId}`}>
                        <code>{entry.job?.jobType ?? entry.jobId.slice(0, 8)}</code>
                      </Link>
                    </td>
                    <td>
                      {entry.job ? <StatusBadge status={entry.job.status} /> : '—'}
                    </td>
                    <td>
                      <code>{entry.errorCode}</code>
                    </td>
                    <td>{entry.attemptNumber}</td>
                    <td>{new Date(entry.quarantinedAt).toISOString()}</td>
                    <td>
                      {entry.job?.status === 'DEAD_LETTERED' ? (
                        <button
                          type="button"
                          className="btn btn-primary"
                          disabled={replayingId === entry.jobId}
                          onClick={() => void handleReplay(entry.jobId)}
                        >
                          {replayingId === entry.jobId ? 'Replaying...' : 'Replay'}
                        </button>
                      ) : (
                        <span className="muted">Replayed</span>
                      )}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </div>
    </section>
  );
}
