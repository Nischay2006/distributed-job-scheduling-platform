import request from 'supertest';
import { beforeAll, describe, expect, it, vi } from 'vitest';

process.env.NODE_ENV = 'test';
process.env.DATABASE_URL = 'postgresql://postgres:postgres@localhost:5432/job_scheduler';
process.env.JWT_SECRET = 'test-only-secret-key-at-least-32-characters-long';

const queryRawMock = vi.fn();
const groupByMock = vi.fn(async () => []);
const outboxCountMock = vi.fn(async () => 0);
const dlqCountMock = vi.fn(async () => 0);
const checkRedisHealthMock = vi.fn(async (): Promise<'up' | 'degraded' | 'disabled'> => 'up');
const checkKafkaHealthMock = vi.fn(async (): Promise<'up' | 'down'> => 'up');

vi.mock('../src/db/prisma', () => ({
  prisma: {
    $queryRaw: queryRawMock,
    $disconnect: vi.fn(),
    job: { groupBy: groupByMock },
    outboxEvent: { count: outboxCountMock },
    dlqEntry: { count: dlqCountMock },
  },
  disconnectDatabase: vi.fn(),
}));

vi.mock('../src/cache/redis.client', () => ({
  checkRedisHealth: checkRedisHealthMock,
  connectRedis: vi.fn(),
  disconnectRedis: vi.fn(),
  getRedisClient: vi.fn(() => null),
}));

vi.mock('../src/messaging/kafka.admin', () => ({
  checkKafkaHealth: checkKafkaHealthMock,
  ensureTopicsExist: vi.fn(),
  getDefaultTopicSpecs: vi.fn(() => []),
}));

let createApp: typeof import('../src/app').createApp;

beforeAll(async () => {
  const mod = await import('../src/app');
  createApp = mod.createApp;
});

describe('Health, readiness, metrics, and auth guard endpoints', () => {
  it('returns 200 on GET /health and /api/v1/health with requestId header', async () => {
    const app = createApp();

    const res = await request(app).get('/health');
    expect(res.status).toBe(200);
    expect(res.body.status).toBe('ok');
    expect(res.headers['x-request-id']).toBeTruthy();

    const v1 = await request(app).get('/api/v1/health');
    expect(v1.status).toBe(200);
    expect(v1.body.status).toBe('ok');
  });

  it('returns 200 on GET /readyz when PostgreSQL, Redis, and Kafka respond', async () => {
    queryRawMock.mockResolvedValueOnce([{ '?column?': 1 }]);
    checkRedisHealthMock.mockResolvedValueOnce('up');
    checkKafkaHealthMock.mockResolvedValueOnce('up');
    const app = createApp();

    const res = await request(app).get('/readyz');
    expect(res.status).toBe(200);
    expect(res.body.status).toBe('ready');
    expect(res.body.checks.database).toBe('up');
    expect(res.body.checks.redis).toBe('up');
    expect(res.body.checks.kafka).toBe('up');
  });

  it('remains ready (200 degraded) when Redis degrades while PostgreSQL is up', async () => {
    queryRawMock.mockResolvedValueOnce([{ '?column?': 1 }]);
    checkRedisHealthMock.mockResolvedValueOnce('degraded');
    const app = createApp();

    const res = await request(app).get('/readyz');
    expect(res.status).toBe(200);
    expect(res.body.status).toBe('degraded');
    expect(res.body.checks.database).toBe('up');
    expect(res.body.checks.redis).toBe('degraded');
  });

  it('returns 503 on GET /readyz when PostgreSQL is unavailable', async () => {
    queryRawMock.mockRejectedValueOnce(new Error('Connection refused'));
    const app = createApp();

    const res = await request(app).get('/readyz');
    expect(res.status).toBe(503);
    expect(res.body.status).toBe('not_ready');
    expect(res.body.checks.database).toBe('down');
  });

  it('exposes Prometheus exposition text at GET /metrics', async () => {
    const app = createApp();
    const res = await request(app).get('/metrics');
    expect(res.status).toBe(200);
    expect(res.headers['content-type']).toContain('text/plain');
    expect(res.text).toContain('outbox_pending_count');
    expect(res.text).toContain('dlq_active_count');
  });

  it('returns 401 on protected /api/v1/jobs and /api/v1/dlq without token', async () => {
    const app = createApp();

    const jobsRes = await request(app).get('/api/v1/jobs');
    expect(jobsRes.status).toBe(401);
    expect(jobsRes.body.error.code).toBe('UNAUTHORIZED');

    const dlqRes = await request(app).get('/api/v1/dlq');
    expect(dlqRes.status).toBe(401);
    expect(dlqRes.body.error.code).toBe('UNAUTHORIZED');
  });

  it('returns 404 JSON envelope for unknown routes', async () => {
    const app = createApp();

    const res = await request(app).get('/api/v1/does-not-exist');
    expect(res.status).toBe(404);
    expect(res.body.error.code).toBe('ROUTE_NOT_FOUND');
  });
});
