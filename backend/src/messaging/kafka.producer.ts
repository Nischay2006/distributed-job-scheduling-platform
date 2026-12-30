import { Kafka, Producer } from 'kafkajs';
import { logger } from '../utils/logger';

export interface PublishMessageInput {
  topic: string;
  key: string;
  value: string;
  headers?: Record<string, string>;
}

export interface MessagePublisher {
  connect(): Promise<void>;
  disconnect(): Promise<void>;
  publish(input: PublishMessageInput): Promise<{ partition: number; offset: string }>;
}

export class KafkaMessagePublisher implements MessagePublisher {
  private readonly producer: Producer;
  private connected = false;

  constructor(kafka: Kafka) {
    this.producer = kafka.producer({
      // Idempotent producer reduces duplicate writes during broker-level retries.
      // Note: this does NOT guarantee exactly-once job execution across the whole system.
      idempotent: true,
      allowAutoTopicCreation: false,
    });
  }

  async connect(): Promise<void> {
    if (this.connected) {
      return;
    }
    await this.producer.connect();
    this.connected = true;
    logger.info('Kafka producer connected');
  }

  async disconnect(): Promise<void> {
    if (!this.connected) {
      return;
    }
    await this.producer.disconnect();
    this.connected = false;
    logger.info('Kafka producer disconnected');
  }

  async publish(input: PublishMessageInput): Promise<{ partition: number; offset: string }> {
    if (!this.connected) {
      throw new Error('Kafka producer is not connected');
    }

    // acks: -1 requires full ISR acknowledgment before resolving.
    const [metadata] = await this.producer.send({
      topic: input.topic,
      acks: -1,
      messages: [
        {
          key: input.key,
          value: input.value,
          headers: input.headers,
        },
      ],
    });

    if (!metadata) {
      throw new Error(`Kafka broker returned no metadata for topic ${input.topic}`);
    }

    return {
      partition: metadata.partition,
      offset: metadata.baseOffset ?? 'unknown',
    };
  }
}
