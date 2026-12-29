import { UserRole } from '@prisma/client';
import { prisma } from '../../db/prisma';

export const publicUserSelect = {
  id: true,
  email: true,
  fullName: true,
  role: true,
  isActive: true,
  createdAt: true,
  updatedAt: true,
} as const;

export class AuthRepository {
  async findByEmail(email: string) {
    return prisma.user.findUnique({
      where: { email },
    });
  }

  async findPublicById(id: string) {
    return prisma.user.findUnique({
      where: { id },
      select: publicUserSelect,
    });
  }

  async createUser(data: {
    email: string;
    passwordHash: string;
    fullName: string;
    role?: UserRole;
  }) {
    return prisma.user.create({
      data: {
        email: data.email,
        passwordHash: data.passwordHash,
        fullName: data.fullName,
        role: data.role ?? UserRole.USER,
      },
      select: publicUserSelect,
    });
  }
}

export const authRepository = new AuthRepository();
