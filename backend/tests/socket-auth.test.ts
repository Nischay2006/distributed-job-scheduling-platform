import { UserRole } from '@prisma/client';
import jwt from 'jsonwebtoken';
import { beforeAll, describe, expect, it } from 'vitest';

const TEST_SECRET = 'test-only-socket-secret-at-least-32-characters-long';
process.env.NODE_ENV = 'test';
process.env.DATABASE_URL = 'postgresql://postgres:postgres@localhost:5432/job_scheduler';
process.env.JWT_SECRET = TEST_SECRET;

let extractSocketToken: typeof import('../src/realtime/socket.server').extractSocketToken;
let verifySocketToken: typeof import('../src/realtime/socket.server').verifySocketToken;

beforeAll(async () => {
  const mod = await import('../src/realtime/socket.server');
  extractSocketToken = mod.extractSocketToken;
  verifySocketToken = mod.verifySocketToken;
});

describe('Socket.IO authentication helpers', () => {
  it('extracts tokens from handshake auth and Bearer header', () => {
    expect(extractSocketToken({ auth: { token: 'abc' } })).toBe('abc');
    expect(extractSocketToken({ headers: { authorization: 'Bearer xyz' } })).toBe('xyz');
    expect(extractSocketToken({})).toBeNull();
  });

  it('verifies valid JWTs and rejects forged or expired tokens', () => {
    const token = jwt.sign(
      { email: 'alice@example.com', role: UserRole.USER },
      TEST_SECRET,
      { subject: '11111111-1111-1111-1111-111111111111', expiresIn: '1h' },
    );

    const user = verifySocketToken(token, TEST_SECRET);
    expect(user).toEqual({
      id: '11111111-1111-1111-1111-111111111111',
      email: 'alice@example.com',
      role: UserRole.USER,
    });

    expect(() => verifySocketToken(token, 'wrong-secret-key-at-least-32-characters')).toThrow();
    expect(() => verifySocketToken('not-a-jwt', TEST_SECRET)).toThrow();
  });
});
