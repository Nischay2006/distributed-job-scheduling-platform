import { describe, expect, it, vi } from 'vitest';
import { LeaseHeartbeatManager } from '../src/worker/lease-heartbeat';

describe('LeaseHeartbeatManager', () => {
  it('renews leases and prevents overlapping ticks', async () => {
    let resolveFirst!: (v: boolean) => void;
    const renewLeaseFn = vi.fn(
      () =>
        new Promise<boolean>((resolve) => {
          resolveFirst = resolve;
        }),
    );
    const onPresenceFn = vi.fn(async () => undefined);

    const manager = new LeaseHeartbeatManager({
      jobId: '11111111-1111-1111-1111-111111111111',
      workerId: 'worker-1',
      fencingToken: 2,
      leaseMs: 30000,
      heartbeatIntervalMs: 10000,
      renewLeaseFn,
      onPresenceFn,
    });

    const firstTick = manager.tick();
    // Second overlapping tick must be skipped immediately.
    const secondTick = await manager.tick();
    expect(secondTick).toBe(false);
    expect(renewLeaseFn).toHaveBeenCalledTimes(1);

    resolveFirst(true);
    expect(await firstTick).toBe(true);
    expect(manager.getRenewalCount()).toBe(1);
    expect(onPresenceFn).toHaveBeenCalledTimes(1);
    manager.stop();
  });

  it('stops and flags lostLease when PostgreSQL rejects fencing token renewal', async () => {
    const onLeaseLost = vi.fn();
    const renewLeaseFn = vi.fn(async () => false);

    const manager = new LeaseHeartbeatManager({
      jobId: '11111111-1111-1111-1111-111111111111',
      workerId: 'worker-stale',
      fencingToken: 1,
      leaseMs: 30000,
      heartbeatIntervalMs: 10000,
      renewLeaseFn,
      onLeaseLost,
    });

    expect(await manager.tick()).toBe(false);
    expect(manager.hasLostLease()).toBe(true);
    expect(onLeaseLost).toHaveBeenCalledTimes(1);

    // Subsequent ticks after stop must not call renewLeaseFn.
    expect(await manager.tick()).toBe(false);
    expect(renewLeaseFn).toHaveBeenCalledTimes(1);
  });

  it('handles transient errors without falsely marking lease lost', async () => {
    const renewLeaseFn = vi.fn(async () => {
      throw new Error('Temporary network blip');
    });

    const manager = new LeaseHeartbeatManager({
      jobId: '11111111-1111-1111-1111-111111111111',
      workerId: 'worker-1',
      fencingToken: 3,
      leaseMs: 30000,
      heartbeatIntervalMs: 10000,
      renewLeaseFn,
    });

    expect(await manager.tick()).toBe(false);
    expect(manager.hasLostLease()).toBe(false);
    manager.stop();
  });
});
