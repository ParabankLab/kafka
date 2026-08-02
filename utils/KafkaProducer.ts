import { Kafka, Producer, RecordMetadata, logLevel } from 'kafkajs';
import { randomUUID } from 'crypto';

/**
 * Co-located interface (like an inner class setup options object)
 */
export interface KafkaProducerOptions {
  clientId?: string;
}

/**
 * Co-located interface defining the input shape for sending messages.
 * Uses generic <T> for typed payloads (objects or strings).
 */
export interface KafkaMessagePayload<T = Record<string, any> | string> {
  key?: string | null;
  value: T;
  headers?: Record<string, any>;
}

export class KafkaProducer {
  private kafka: Kafka;
  private producer: Producer | null = null;
  private isConnected: boolean = false;

  constructor(
    brokers: string[] = ['localhost:9092'],
    options: KafkaProducerOptions = {}
  ) {
    this.kafka = new Kafka({
      clientId: options.clientId || `test-producer-${Date.now()}`,
      brokers,
      logLevel: logLevel.ERROR,
    });
  }

  async connect(): Promise<void> {
    if (this.isConnected) return;

    this.producer = this.kafka.producer({
      maxInFlightRequests: 1,
      idempotent: true, // Guarantees exactly-once in-order delivery per partition
    });

    await this.producer.connect();
    this.isConnected = true;
  }

  /**
   * Sends messages to a target topic. Automatically injects event IDs and correlation tracing
   * into object payloads and headers to ensure deterministic Playwright test assertions.
   */
  async sendMessage<T = Record<string, any>>(
    topic: string,
    messages: KafkaMessagePayload<T>[]
  ): Promise<RecordMetadata[]> {
    if (!this.isConnected || !this.producer) {
      throw new Error('Producer not connected. Call connect() first.');
    }

    const formattedMessages = messages.map((msg) => {
      let payload = msg.value;

      // Inject unique event metadata if the value is an object payload
      if (typeof payload === 'object' && payload !== null) {
        payload = {
          eventId: (payload as any).eventId || randomUUID(),
          timestamp: (payload as any).timestamp || new Date().toISOString(),
          ...payload,
        };
      }

      return {
        key: msg.key || null,
        value: typeof payload === 'string' ? payload : JSON.stringify(payload),
        headers: {
          'correlation-id': randomUUID(),
          ...msg.headers,
        },
      };
    });

    return await this.producer.send({
      topic,
      messages: formattedMessages,
    });
  }

  async disconnect(): Promise<void> {
    if (this.producer) {
      await this.producer.disconnect();
      this.isConnected = false;
    }
  }
}