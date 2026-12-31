import { describe, expect, it } from 'vitest';
import { computeRetryDelayMs } from '../src/utils/retry';

describe('Exponential retry backoff with bounded jitter', () => {
  it('computes exact exponential delays when jitterRatio is 0', () => {
    expect(computeRetryDelayMs(1, 1000, 10000, { jitterRatio: 0 })).toBe(1000);
    expect(computeRetryDelayMs(2, 1000, 10000, { jitterRatio: 0 })).toBe(2000);
    expect(computeRetryDelayMs(3, 1000, 10000, { jitterRatio: 0 })).toBe(4000);
    expect(computeRetryDelayMs(4, 1000, 10000, { jitterRatio: 0 })).toBe(8000);
    expect(computeRetryDelayMs(5, 1000, 10000, { jitterRatio: 0 })).toBe(10000);
  });

  it('applies bounded symmetric jitter deterministically using injected randomFn', () => {
    // rawDelay = 4000, jitterRatio = 0.25 -> bounds [3000, 5000]
    expect(
      computeRetryDelayMs(3, 1000, 20000, { jitterRatio: 0.25, randomFn: () => 0 }),
    ).toBe(3000);
    expect(
      computeRetryDelayMs(3, 1000, 20000, { jitterRatio: 0.25, randomFn: () => 0.5 }),
    ).toBe(4000);
    expect(
      computeRetryDelayMs(3, 1000, 20000, { jitterRatio: 0.25, randomFn: () => 1 }),
    ).toBe(5000);
  });

  it('never exceeds maxDelayMs or drops below 0', () => {
    expect(
      computeRetryDelayMs(10, 1000, 10000, { jitterRatio: 0.5, randomFn: () => 1 }),
    ).toBe(10000);
    expect(
      computeRetryDelayMs(1, 1000, 10000, { jitterRatio: 1, randomFn: () => 0 }),
    ).toBe(0);
  });
});
