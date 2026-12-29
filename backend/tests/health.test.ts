import request from 'supertest';
import { beforeAll, describe, expect, it, vi } from 'vitest';

process.env.NODE_ENV = 'test';
process.env.DATABASE_URL = 'postgresql://postgres:postgres@localhost:5432/job_scheduler';
process.env.JWT_SECRET = 'test-only-secret-key-at-least-32-characters-long';

const queryRawMock = vi.fn();

vi.mock('../src/db/prisma', () => ({
  prisma: {
    $queryRaw: queryRawMock,
    $disconnect: vi.fn(),
  },
  disconnectDatabase: vi.fn(),
}));

let createApp: typeof import('../src/app').createApp;

beforeAll(async () => {
  const mod = await import('../src/app');
  createApp = mod.createApp;
});

describe('Health and readiness endpoints', () => {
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

  it('returns 200 on GET /readyz when PostgreSQL responds', async () => {
    queryRawMock.mockResolvedValueOnce([{ '?column?': 1 }]);
    const app = createApp();

    const res = await request(app).get('/readyz');
    expect(res.status).toBe(200);
    expect(res.body.status).toBe('ready');
    expect(res.body.checks.database).toBe('up');
  });

  it('returns 503 on GET /readyz when PostgreSQL is unavailable', async () => {
    queryRawMock.mockRejectedValueOnce(new Error('Connection refused'));
    const app = createApp();

    const res = await request(app).get('/readyz');
    expect(res.status).toBe(503);
    expect(res.body.status).toBe('not_ready');
    expect(res.body.checks.database).toBe('down');
  });

  it('returns 401 on protected /api/v1/jobs without token', async () => {
    const app = createApp();

    const res = await request(app).get('/api/v1/jobs');
    expect(res.status).toBe(401);
    expect(res.body.error.code).toBe('UNAUTHORIZED');
  });

  it('returns 404 JSON envelope for unknown routes', async () => {
    const app = createApp();

    const res = await request(app).get('/api/v1/does-not-exist');
    expect(res.status).toBe(404);
    expect(res.body.error.code).toBe('ROUTE_NOT_FOUND');
  });
});
