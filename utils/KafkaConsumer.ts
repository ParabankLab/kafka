import { Kafka, Consumer, logLevel } from 'kafkajs';

export interface KafkaConsumerOptions {
  clientId?: string;
}

export interface ConsumedMessage<T = any> {
  topic: string;
  partition: number;
  offset: string;
  key: string | null;
  value: T;
  timestamp: string;
  headers: Record<string, any> | undefined;
}

export class KafkaConsumer {
  private kafka: Kafka;
  private consumer: Consumer | null = null;
  private messages: ConsumedMessage[] = [];
  private isConnected: boolean = false;

  constructor(
    brokers: string[] = ['localhost:9092'],
    options: KafkaConsumerOptions = {}
  ) {
    this.kafka = new Kafka({
      clientId: options.clientId || `test-consumer-${Date.now()}`,
      brokers,
      logLevel: logLevel.ERROR,
    });
  }

  async connect(): Promise<void> {
    if (this.isConnected) return;

    this.consumer = this.kafka.consumer({
      groupId: `test-group-${Date.now()}`,
      sessionTimeout: 30000,
      heartbeatInterval: 10000,
    });

    await this.consumer.connect();
    this.isConnected = true;
  }

  async subscribe(topic: string): Promise<void> {
    if (!this.isConnected || !this.consumer) {
      throw new Error('Consumer not connected. Call connect() first.');
    }
    await this.consumer.subscribe({ topic, fromBeginning: false });
  }

  async startConsuming(): Promise<void> {
    if (!this.consumer) {
      throw new Error('Consumer not initialized.');
    }

    await this.consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        try {
          this.messages.push({
            topic,
            partition,
            offset: message.offset,
            key: message.key ? message.key.toString() : null,
            value: message.value ? JSON.parse(message.value.toString()) : null,
            timestamp: message.timestamp,
            headers: message.headers as Record<string, any> | undefined,
          });
        } catch (error) {
          console.error('Error parsing message:', error);
        }
      },
    });
  }

  async disconnect(): Promise<void> {
    if (this.consumer) {
      await this.consumer.disconnect();
      this.isConnected = false;
    }
  }

  getMessages<T = any>(): ConsumedMessage<T>[] {
    return [...this.messages];
  }

  clearMessages(): void {
    this.messages = [];
  }

  async waitForMessages(count: number, timeoutMs: number = 10000): Promise<ConsumedMessage[]> {
    const startTime = Date.now();

    while (this.messages.length < count) {
      if (Date.now() - startTime > timeoutMs) {
        throw new Error(
          `Timeout waiting for ${count} messages. Got ${this.messages.length} messages after ${timeoutMs}ms`
        );
      }
      await new Promise((resolve) => setTimeout(resolve, 100));
    }

    return this.messages.slice(-count);
  }

  /**
   * Ideal for Playwright tests: Polls until a message matching your predicate (e.g. eventId) arrives.
   */
  async waitForMatchingMessage<T = any>(
    predicate: (msg: ConsumedMessage<T>) => boolean,
    timeoutMs: number = 10000
  ): Promise<ConsumedMessage<T>> {
    const startTime = Date.now();

    while (Date.now() - startTime < timeoutMs) {
      const match = this.messages.find(predicate);
      if (match) {
        return match as ConsumedMessage<T>;
      }
      await new Promise((resolve) => setTimeout(resolve, 100));
    }

    throw new Error(`Timeout waiting for matching message after ${timeoutMs}ms`);
  }

  findMessage<T = any>(predicate: (msg: ConsumedMessage<T>) => boolean): ConsumedMessage<T> | undefined {
    return this.messages.find(predicate) as ConsumedMessage<T> | undefined;
  }

  findMessages<T = any>(predicate: (msg: ConsumedMessage<T>) => boolean): ConsumedMessage<T>[] {
    return this.messages.filter(predicate) as ConsumedMessage<T>[];
  }

  getMessageCount(): number {
    return this.messages.length;
  }

  getLastMessage<T = any>(): ConsumedMessage<T> | null {
    return (this.messages[this.messages.length - 1] as ConsumedMessage<T>) || null;
  }
}