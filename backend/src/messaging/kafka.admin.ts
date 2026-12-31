import { Kafka } from 'kafkajs';
import { kafkaEnv } from '../config/kafka-env';
import { logger } from '../utils/logger';

export interface TopicSpec {
  topic: string;
  numPartitions: number;
  replicationFactor: number;
}

export function getDefaultTopicSpecs(): TopicSpec[] {
  return [
    {
      topic: kafkaEnv.KAFKA_JOB_READY_TOPIC,
      numPartitions: kafkaEnv.KAFKA_JOB_READY_PARTITIONS,
      replicationFactor: kafkaEnv.KAFKA_REPLICATION_FACTOR,
    },
    {
      topic: kafkaEnv.KAFKA_JOB_STATUS_TOPIC,
      numPartitions: kafkaEnv.KAFKA_JOB_READY_PARTITIONS,
      replicationFactor: kafkaEnv.KAFKA_REPLICATION_FACTOR,
    },
    {
      topic: kafkaEnv.KAFKA_JOB_DLQ_TOPIC,
      numPartitions: kafkaEnv.KAFKA_JOB_READY_PARTITIONS,
      replicationFactor: kafkaEnv.KAFKA_REPLICATION_FACTOR,
    },
  ];
}

export async function ensureTopicsExist(
  kafka: Kafka,
  specs: TopicSpec[] = getDefaultTopicSpecs(),
): Promise<void> {
  if (!kafkaEnv.KAFKA_PROVISION_TOPICS) {
    logger.info('Skipping automatic Kafka topic provisioning (KAFKA_PROVISION_TOPICS=false)');
    return;
  }

  const admin = kafka.admin();
  await admin.connect();
  try {
    const existing = new Set(await admin.listTopics());
    const missing = specs.filter((spec) => !existing.has(spec.topic));

    if (missing.length === 0) {
      logger.info('Required Kafka topics already exist', {
        topics: specs.map((s) => s.topic),
      });
      return;
    }

    const created = await admin.createTopics({
      waitForLeaders: true,
      topics: missing.map((spec) => ({
        topic: spec.topic,
        numPartitions: spec.numPartitions,
        replicationFactor: spec.replicationFactor,
      })),
    });

    logger.info('Kafka topic provisioning checked', {
      created,
      topics: missing.map((s) => ({
        topic: s.topic,
        numPartitions: s.numPartitions,
        replicationFactor: s.replicationFactor,
      })),
    });
  } finally {
    await admin.disconnect();
  }
}

export async function checkKafkaHealth(kafka: Kafka): Promise<'up' | 'down'> {
  const admin = kafka.admin();
  try {
    await admin.connect();
    await admin.listTopics();
    return 'up';
  } catch {
    return 'down';
  } finally {
    try {
      await admin.disconnect();
    } catch {
      // ignore disconnect cleanup errors
    }
  }
}
