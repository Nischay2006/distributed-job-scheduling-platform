import dotenv from 'dotenv';
import { z } from 'zod';

dotenv.config();

const kafkaEnvSchema = z.object({
  KAFKA_BROKERS: z.string().min(1).default('localhost:9092'),
  KAFKA_CLIENT_ID: z.string().min(1).default('job-scheduler-platform'),
  KAFKA_JOB_READY_TOPIC: z.string().min(1).default('job.dispatch'),
  KAFKA_JOB_STATUS_TOPIC: z.string().min(1).default('job.status'),
  KAFKA_JOB_DLQ_TOPIC: z.string().min(1).default('job.dlq'),
  KAFKA_JOB_READY_PARTITIONS: z.coerce.number().int().min(1).max(64).default(3),
  KAFKA_REPLICATION_FACTOR: z.coerce.number().int().min(1).max(5).default(1),
  KAFKA_CONSUMER_GROUP: z.string().min(1).default('job-execution-workers'),
  KAFKA_STATUS_CONSUMER_GROUP: z.string().min(1).default('job-status-realtime'),
  KAFKA_CONNECT_TIMEOUT_MS: z.coerce.number().int().min(1000).default(10000),
  KAFKA_REQUEST_TIMEOUT_MS: z.coerce.number().int().min(1000).default(30000),
  KAFKA_PROVISION_TOPICS: z
    .enum(['true', 'false'])
    .default('true')
    .transform((v) => v === 'true'),
});

const parsed = kafkaEnvSchema.safeParse(process.env);

if (!parsed.success) {
  const formatted = parsed.error.issues
    .map((issue) => `${issue.path.join('.')}: ${issue.message}`)
    .join('; ');
  throw new Error(`Invalid Kafka environment configuration: ${formatted}`);
}

export const kafkaEnv = Object.freeze({
  ...parsed.data,
  brokers: parsed.data.KAFKA_BROKERS.split(',')
    .map((broker) => broker.trim())
    .filter(Boolean),
});

export type KafkaEnv = typeof kafkaEnv;
