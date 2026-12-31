export interface RetryBackoffOptions {
  /**
   * Fraction of the raw exponential delay used as symmetric jitter.
   * For example, 0.25 gives random delays within [raw * 0.75, min(maxDelayMs, raw * 1.25)].
   */
  jitterRatio?: number;
  /**
   * Injectable random generator returning a value in [0, 1).
   * Enables deterministic unit testing.
   */
  randomFn?: () => number;
}

/**
 * Computes bounded exponential backoff delay in milliseconds with optional bounded jitter.
 * - Attempt 1 -> baseDelayMs
 * - Attempt 2 -> baseDelayMs * 2
 * - Attempt N -> min(maxDelayMs, baseDelayMs * 2^(N-1)), adjusted by bounded jitter.
 */
export function computeRetryDelayMs(
  attemptCount: number,
  baseDelayMs: number,
  maxDelayMs: number,
  options: RetryBackoffOptions = {},
): number {
  const safeBase = Math.max(0, baseDelayMs);
  const safeMax = Math.max(safeBase, maxDelayMs);
  const exponent = Math.max(0, Math.floor(attemptCount) - 1);
  const rawDelay = Math.min(safeMax, safeBase * Math.pow(2, exponent));

  const rawRatio = options.jitterRatio ?? 0;
  const jitterRatio = Math.max(0, Math.min(1, rawRatio));

  if (jitterRatio === 0 || rawDelay === 0) {
    return Math.round(rawDelay);
  }

  const randomValue = options.randomFn ? options.randomFn() : Math.random();
  const clampedRandom = Math.max(0, Math.min(1, randomValue));
  const jitterSpan = rawDelay * jitterRatio;
  // Map [0, 1] -> [-jitterSpan, +jitterSpan]
  const offset = (clampedRandom * 2 - 1) * jitterSpan;
  return Math.round(Math.min(safeMax, Math.max(0, rawDelay + offset)));
}
