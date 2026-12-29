import { UserRole } from '@prisma/client';
import bcrypt from 'bcryptjs';
import jwt from 'jsonwebtoken';
import { env } from '../../config/env';
import { AppError } from '../../utils/app-error';
import { authRepository, AuthRepository } from './auth.repository';
import { LoginInput, RegisterInput } from './auth.schemas';

export class AuthService {
  constructor(private readonly repo: AuthRepository = authRepository) {}

  private signToken(user: { id: string; email: string; role: UserRole }): string {
    const options: jwt.SignOptions = {
      expiresIn: env.JWT_EXPIRES_IN as jwt.SignOptions['expiresIn'],
      subject: user.id,
    };
    return jwt.sign({ email: user.email, role: user.role }, env.JWT_SECRET, options);
  }

  async register(input: RegisterInput) {
    const existing = await this.repo.findByEmail(input.email);
    if (existing) {
      throw AppError.conflict('An account with this email already exists', 'EMAIL_ALREADY_EXISTS');
    }

    const passwordHash = await bcrypt.hash(input.password, env.BCRYPT_SALT_ROUNDS);
    // Self-registration always creates standard USER accounts.
    const user = await this.repo.createUser({
      email: input.email,
      passwordHash,
      fullName: input.fullName,
      role: UserRole.USER,
    });

    const token = this.signToken(user);
    return { token, user };
  }

  async login(input: LoginInput) {
    const userRecord = await this.repo.findByEmail(input.email);
    if (!userRecord) {
      throw AppError.unauthorized('Invalid email or password', 'INVALID_CREDENTIALS');
    }

    if (!userRecord.isActive) {
      throw AppError.forbidden('Account is deactivated', 'ACCOUNT_INACTIVE');
    }

    const passwordMatches = await bcrypt.compare(input.password, userRecord.passwordHash);
    if (!passwordMatches) {
      throw AppError.unauthorized('Invalid email or password', 'INVALID_CREDENTIALS');
    }

    const user = {
      id: userRecord.id,
      email: userRecord.email,
      fullName: userRecord.fullName,
      role: userRecord.role,
      isActive: userRecord.isActive,
      createdAt: userRecord.createdAt,
      updatedAt: userRecord.updatedAt,
    };

    const token = this.signToken(user);
    return { token, user };
  }

  async getCurrentUser(userId: string) {
    const user = await this.repo.findPublicById(userId);
    if (!user) {
      throw AppError.notFound('User not found', 'USER_NOT_FOUND');
    }
    return user;
  }
}

export const authService = new AuthService();
