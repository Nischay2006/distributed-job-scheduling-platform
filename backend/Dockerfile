# Stage 1: Build TypeScript backend and generate Prisma Client
FROM node:22-alpine AS builder

WORKDIR /app

COPY package.json ./
COPY prisma ./prisma

# Switch to `npm ci` once package-lock.json is committed.
RUN npm install

COPY tsconfig.json ./
COPY src ./src

RUN npx prisma generate
RUN npm run build
# Note: Dev deps remain available in Day 3 local image so `prisma migrate deploy` runs offline.
# Day 6 production hardening will split migrations into a dedicated step and prune dev deps.

# Stage 2: Minimal runtime image running as non-root user
FROM node:22-alpine AS runtime

WORKDIR /app
ENV NODE_ENV=production

# OpenSSL is required by Prisma query engine on Alpine Linux.
RUN apk add --no-cache openssl

COPY --from=builder --chown=node:node /app/package.json ./package.json
COPY --from=builder --chown=node:node /app/node_modules ./node_modules
COPY --from=builder --chown=node:node /app/prisma ./prisma
COPY --from=builder --chown=node:node /app/dist ./dist

USER node

EXPOSE 4000

HEALTHCHECK --interval=15s --timeout=5s --start-period=10s --retries=3 \
  CMD wget -qO- http://127.0.0.1:4000/healthz || exit 1

CMD ["sh", "-c", "npx prisma migrate deploy && node dist/server.js"]
