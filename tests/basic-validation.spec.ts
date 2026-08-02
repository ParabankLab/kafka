import { test, expect } from '@playwright/test';
import { KafkaConsumer } from '../utils/KafkaConsumer';
import { KafkaProducer } from '../utils/KafkaProducer';

let consumer: KafkaConsumer;
let producer: KafkaProducer;

test.beforeAll(async () => {
    consumer = new KafkaConsumer();
    producer = new KafkaProducer();
    await consumer.connect();
    await consumer.subscribe('test-topic');
    await consumer.startConsuming();
    await producer.connect();
});

test.afterAll(async () => {
    await consumer.disconnect();
    await producer.disconnect();
});

test.describe('Basic Kafka Message Validation', () => {
    test('should produce and validate a message', async () => {
        consumer.clearMessages();

        const orderId = `order-${Date.now()}`;

        await producer.sendMessage('test-topic', [
            {
                key: orderId,
                value: {
                    orderId,
                    customerId: 'cust-123',
                    amount: 100,
                    currency: 'USD',
                    status: 'pending',
                    createdAt: new Date().toISOString(),
                },
            },
        ]);

        const message = await consumer.waitForMatchingMessage(
            (msg) => msg.key === orderId,
            5000
        );

        expect(message.value).toMatchObject({
            orderId,
            customerId: 'cust-123',
            amount: 100,
            currency: 'USD',
            status: 'pending',
        });

        expect(message.key).toBe(orderId);
        expect(message.topic).toBe('test-topic');
    });

    test('should filter messages by criteria', async () => {
        consumer.clearMessages();

        // Fix: Unique prefix per test execution to prevent cross-test pollution
        const batchId = `batch-${Date.now()}`;

        for (let i = 1; i <= 3; i++) {
            await producer.sendMessage('test-topic', [
                {
                    key: `${batchId}-order-${i}`,
                    value: {
                        orderId: `${batchId}-order-${i}`,
                        amount: 50 * i, // 50, 100, 150
                        status: 'pending',
                    },
                },
            ]);
        }

        // Wait until all 3 messages from THIS batch arrive
        await consumer.waitForMatchingMessage(
            (msg) => msg.key === `${batchId}-order-3`,
            5000
        );

        // Find high-value orders (> 70) specifically belonging to this batch
        const highValueOrders = consumer.findMessages(
            (msg) => msg.key?.startsWith(batchId) && msg.value.amount > 70
        );

        expect(highValueOrders).toHaveLength(2);
        expect(highValueOrders[0].value.amount).toBe(100);
        expect(highValueOrders[1].value.amount).toBe(150);
    });

    test('should validate message structure', async () => {
        consumer.clearMessages();

        // Fix: Dynamic key for isolated assertion
        const paymentKey = `payment-${Date.now()}`;

        await producer.sendMessage('test-topic', [
            {
                key: paymentKey,
                value: {
                    transactionId: 'txn-123',
                    amount: 50.0,
                    currency: 'USD',
                },
            },
        ]);

        // Fix: Deterministic match instead of index messages[0]
        const message = await consumer.waitForMatchingMessage(
            (msg) => msg.key === paymentKey,
            5000
        );

        expect(message.value).toHaveProperty('transactionId');
        expect(message.value).toHaveProperty('amount');
        expect(message.value).toHaveProperty('currency');

        expect(typeof message.value.transactionId).toBe('string');
        expect(typeof message.value.amount).toBe('number');
        expect(message.value.amount).toBeGreaterThan(0);
    });
});