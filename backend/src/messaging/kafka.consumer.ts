import { Consumer, EachMessagePayload, Kafka } from 'kafkajs';
import { logger } from '../utils/logger';

export interface ConsumedMessageContext {
  topic: string;
  partition: number;
  offset: string;
  key: string | null;
  value: Buffer | null;
  headers: Record<string, string>;
  heartbeat: () => Promise<void>;
  commitOffset: () => Promise<void>;
}

export class KafkaMessageConsumer {
  private readonly consumer: Consumer;
  private connected = false;

  constructor(
    kafka: Kafka,
    private readonly groupId: string,
    private readonly topic: string,
  ) {
    this.consumer = kafka.consumer({
      groupId: this.groupId,
      allowAutoTopicCreation: false,
    });
  }

  private normalizeHeaders(headers: EachMessagePayload['message']['headers']): Record<string, string> {
    const out: Record<string, string> = {};
    if (!headers) {
      return out;
    }
    for (const [k, v] of Object.entries(headers)) {
      if (typeof v === 'string') {
        out[k] = v;
      } else if (Buffer.isBuffer(v)) {
        out[k] = v.toString('utf8');
      }
    }
    return out;
  }

  async start(
    handler: (ctx: ConsumedMessageContext) => Promise<void>,
    options: { partitionsConsumedConcurrently?: number } = {},
  ): Promise<void> {
    await this.consumer.connect();
    this.connected = true;

    await this.consumer.subscribe({
      topic: this.topic,
      // Ensures a brand-new consumer group does not skip events published before its first boot.
      // Once offsets are committed, Kafka resumes from the committed offset.
      fromBeginning: true,
    });

    logger.info('Kafka consumer subscribed', {
      groupId: this.groupId,
      topic: this.topic,
    });

    await this.consumer.run({
      // Manual offset commits guarantee we never acknowledge before durable DB decisions.
      autoCommit: false,
      partitionsConsumedConcurrently: options.partitionsConsumedConcurrently ?? 1,
      eachMessage: async ({ topic, partition, message, heartbeat }) => {
        const nextOffset = (BigInt(message.offset) + 1n).toString();
        let committed = false;

        const commitOffset = async () => {
          if (committed) {
            return;
          }
          await this.consumer.commitOffsets([
            {
              topic,
              partition,
              offset: nextOffset,
            },
          ]);
          committed = true;
        };

        await handler({
          topic,
          partition,
          offset: message.offset,
          key: message.key ? message.key.toString('utf8') : null,
          value: message.value,
          headers: this.normalizeHeaders(message.headers),
          heartbeat,
          commitOffset,
        });
      },
    });
  }

  async stop(): Promise<void> {
    if (!this.connected) {
      return;
    }
    await this.consumer.disconnect();
    this.connected = false;
    logger.info('Kafka consumer disconnected', {
      groupId: this.groupId,
      topic: this.topic,
    });
  }
}
