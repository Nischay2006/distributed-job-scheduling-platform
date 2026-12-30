import { Kafka, logLevel as KafkaLogLevel } from 'kafkajs';
import { kafkaEnv } from '../config/kafka-env';
import { logger } from '../utils/logger';

function mapKafkaLogLevel(level: KafkaLogLevel): 'debug' | 'info' | 'warn' | 'error' {
  switch (level) {
    case KafkaLogLevel.ERROR:
      return 'error';
    case KafkaLogLevel.WARN:
      return 'warn';
    case KafkaLogLevel.INFO:
      return 'info';
    case KafkaLogLevel.DEBUG:
    default:
      return 'debug';
  }
}

export function createKafkaClient(clientIdSuffix?: string): Kafka {
  const clientId = clientIdSuffix
    ? `${kafkaEnv.KAFKA_CLIENT_ID}-${clientIdSuffix}`
    : kafkaEnv.KAFKA_CLIENT_ID;

  return new Kafka({
    clientId,
    brokers: kafkaEnv.brokers,
    connectionTimeout: kafkaEnv.KAFKA_CONNECT_TIMEOUT_MS,
    requestTimeout: kafkaEnv.KAFKA_REQUEST_TIMEOUT_MS,
    retry: {
      initialRetryTime: 300,
      retries: 8,
    },
    logLevel: KafkaLogLevel.WARN,
    logCreator: () => ({ level, log }) => {
      const mapped = mapKafkaLogLevel(level);
      const { message, ...rest } = log;
      logger[mapped](`[kafkajs] ${message}`, rest);
    },
  });
}
