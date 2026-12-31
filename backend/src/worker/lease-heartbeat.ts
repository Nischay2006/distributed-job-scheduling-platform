import { metrics } from '../observability/metrics';
import { logger } from '../utils/logger';

export interface LeaseRenewalParams {
  jobId: string;
  workerId: string;
  fencingToken: number;
  newExpiresAt: Date;
}

export interface LeaseHeartbeatOptions {
  jobId: string;
  workerId: string;
  fencingToken: number;
  leaseMs: number;
  heartbeatIntervalMs: number;
  renewLeaseFn: (params: LeaseRenewalParams) => Promise<boolean>;
  onPresenceFn?: () => Promise<void>;
  onLeaseLost?: () => void;
}

/**
 * Periodically renews a worker's authoritative PostgreSQL execution lease
 * while a job is running.
 *
 * Guarantees:
 * - Never overlaps two renewal calls (`inFlight` guard).
 * - Stops immediately if PostgreSQL rejects renewal (fencing mismatch / lost lease).
 * - Always clears timers safely via `stop()`.
 */
export class LeaseHeartbeatManager {
  private timer: NodeJS.Timeout | null = null;
  private inFlight = false;
  private stopped = false;
  private lostLease = false;
  private renewalCount = 0;

  constructor(private readonly options: LeaseHeartbeatOptions) {}

  start(): void {
    if (this.timer || this.stopped) {
      return;
    }
    this.timer = setInterval(() => {
      void this.tick();
    }, this.options.heartbeatIntervalMs);
    this.timer.unref();
  }

  hasLostLease(): boolean {
    return this.lostLease;
  }

  getRenewalCount(): number {
    return this.renewalCount;
  }

  async tick(): Promise<boolean> {
    if (this.stopped || this.inFlight) {
      return false;
    }

    this.inFlight = true;
    try {
      const newExpiresAt = new Date(Date.now() + this.options.leaseMs);
      const renewed = await this.options.renewLeaseFn({
        jobId: this.options.jobId,
        workerId: this.options.workerId,
        fencingToken: this.options.fencingToken,
        newExpiresAt,
      });

      if (!renewed) {
        this.lostLease = true;
        metrics.incrementCounter(
          'worker_heartbeat_lost_lease_total',
          'Worker lease renewals rejected due to lost lease or fencing mismatch',
          { workerId: this.options.workerId },
        );
        logger.warn('Worker lost execution lease during heartbeat renewal; stopping heartbeat', {
          workerId: this.options.workerId,
          jobId: this.options.jobId,
          fencingToken: this.options.fencingToken,
        });
        this.stop();
        this.options.onLeaseLost?.();
        return false;
      }

      this.renewalCount += 1;
      metrics.incrementCounter('worker_heartbeats_total', 'Successful worker lease renewals', {
        workerId: this.options.workerId,
      });

      if (this.options.onPresenceFn) {
        await this.options.onPresenceFn();
      }

      logger.debug('Worker renewed execution lease', {
        workerId: this.options.workerId,
        jobId: this.options.jobId,
        fencingToken: this.options.fencingToken,
        leaseExpiresAt: newExpiresAt.toISOString(),
        renewalCount: this.renewalCount,
      });
      return true;
    } catch (err) {
      metrics.incrementCounter(
        'worker_heartbeat_errors_total',
        'Transient errors during worker lease renewal',
        { workerId: this.options.workerId },
      );
      logger.warn('Worker heartbeat renewal failed (will retry on next tick)', {
        workerId: this.options.workerId,
        jobId: this.options.jobId,
        fencingToken: this.options.fencingToken,
        err: err instanceof Error ? err.message : String(err),
      });
      return false;
    } finally {
      this.inFlight = false;
    }
  }

  stop(): void {
    this.stopped = true;
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
    }
  }
}
