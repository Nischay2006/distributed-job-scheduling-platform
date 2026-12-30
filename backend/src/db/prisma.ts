import { PrismaClient } from '@prisma/client';
import { baseEnv } from '../config/base-env';

declare global {
  // Prevent multiple PrismaClient instances during hot reload in development.
  // eslint-disable-next-line no-var
  var __prisma__: PrismaClient | undefined;
}

export const prisma =
  global.__prisma__ ??
  new PrismaClient({
    log: baseEnv.NODE_ENV === 'development' ? ['warn', 'error'] : ['error'],
  });

if (baseEnv.NODE_ENV !== 'production') {
  global.__prisma__ = prisma;
}

export async function disconnectDatabase(): Promise<void> {
  await prisma.$disconnect();
}
