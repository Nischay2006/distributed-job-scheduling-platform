import React, { useState } from 'react';
import { Link, useNavigate } from 'react-router-dom';
import { ApiClientError } from '../api/client';
import { createJob } from '../api/jobs.api';
import { ErrorState } from '../components/ErrorState';

export function CreateJobPage() {
  const navigate = useNavigate();
  const [jobType, setJobType] = useState('email.send');
  const [payloadText, setPayloadText] = useState('{\n  "to": "alice@example.com"\n}');
  const [scheduleType, setScheduleType] = useState<'IMMEDIATE' | 'DELAYED'>('IMMEDIATE');
  const [scheduledAt, setScheduledAt] = useState('');
  const [maxAttempts, setMaxAttempts] = useState(3);
  const [idempotencyKey, setIdempotencyKey] = useState('');
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    setError(null);

    let parsedPayload: Record<string, unknown>;
    try {
      const value = JSON.parse(payloadText);
      if (!value || typeof value !== 'object' || Array.isArray(value)) {
        setError('Payload must be a valid JSON object.');
        return;
      }
      parsedPayload = value as Record<string, unknown>;
    } catch {
      setError('Payload is not valid JSON.');
      return;
    }

    setSubmitting(true);
    try {
      const result = await createJob({
        jobType,
        payload: parsedPayload,
        scheduleType,
        ...(scheduleType === 'DELAYED' && scheduledAt
          ? { scheduledAt: new Date(scheduledAt).toISOString() }
          : {}),
        maxAttempts,
        ...(idempotencyKey.trim() ? { idempotencyKey: idempotencyKey.trim() } : {}),
      });
      navigate(`/jobs/${result.job.id}`);
    } catch (err) {
      setError(err instanceof ApiClientError ? err.message : 'Failed to create job.');
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <section className="stack">
      <div className="page-header">
        <h1>Create Job</h1>
        <Link to="/" className="btn btn-secondary">
          Back to Dashboard
        </Link>
      </div>
      <div className="card">
        {error && <ErrorState message={error} />}
        <form onSubmit={handleSubmit} className="form-grid">
          <label>
            Job Type
            <input
              type="text"
              value={jobType}
              onChange={(e) => setJobType(e.target.value)}
              required
              placeholder="e.g. email.send"
            />
          </label>
          <label>
            Schedule Type
            <select
              value={scheduleType}
              onChange={(e) => setScheduleType(e.target.value as 'IMMEDIATE' | 'DELAYED')}
            >
              <option value="IMMEDIATE">IMMEDIATE</option>
              <option value="DELAYED">DELAYED</option>
            </select>
          </label>
          {scheduleType === 'DELAYED' && (
            <label>
              Run At (local time, sent as UTC ISO-8601)
              <input
                type="datetime-local"
                value={scheduledAt}
                onChange={(e) => setScheduledAt(e.target.value)}
                required
              />
            </label>
          )}
          <label>
            Max Attempts (1–10)
            <input
              type="number"
              min={1}
              max={10}
              value={maxAttempts}
              onChange={(e) => setMaxAttempts(Number(e.target.value))}
            />
          </label>
          <label>
            Idempotency Key (optional)
            <input
              type="text"
              value={idempotencyKey}
              onChange={(e) => setIdempotencyKey(e.target.value)}
              placeholder="e.g. welcome-alice-001"
            />
          </label>
          <label>
            JSON Payload
            <textarea
              rows={6}
              value={payloadText}
              onChange={(e) => setPayloadText(e.target.value)}
              required
            />
          </label>
          <button type="submit" className="btn btn-primary" disabled={submitting}>
            {submitting ? 'Submitting...' : 'Submit Job'}
          </button>
        </form>
      </div>
    </section>
  );
}
