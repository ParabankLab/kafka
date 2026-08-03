import { test, expect } from '@playwright/test';
import { KafkaConsumer } from '../utils/KafkaConsumer';
import { KafkaProducer } from '../utils/KafkaProducer';
import { buildOrderPayload } from '../testdata/order.factory';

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

test.describe('Kafka Event Verification', () => {

    test('should produce and consume a single order event', async () => {
        consumer.clearMessages();

        // 1. Generate clean test data
        const orderData = buildOrderPayload({ amount: 99.99 });

        // 2. Produce event
        await producer.sendMessage('test-topic', [
            { key: orderData.orderId, value: orderData },
        ]);

        // 3. Assert target message was received
        const message = await consumer.waitForMatchingMessage(
            (msg) => msg.key === orderData.orderId,
            5000
        );
        expect(message.value).toMatchObject(orderData as unknown as Record<string, unknown>);
        expect(message.key).toBe(orderData.orderId);
    });

    test('should correctly filter high-value orders from a batch', async () => {
        consumer.clearMessages();

        const batchId = `batch-${Date.now()}`;

        // Generate a batch of orders using our factory with overrides
        const orders = [50, 100, 150].map((amount, idx) =>
            buildOrderPayload({
                orderId: `${batchId}-order-${idx + 1}`,
                amount,
            })
        );

        // Send the batch
        await producer.sendMessage(
            'test-topic',
            orders.map((order) => ({ key: order.orderId, value: order }))
        );

        // Wait until the last order arrives in consumer
        const lastOrder = orders[orders.length - 1];
        await consumer.waitForMatchingMessage((msg) => msg.key === lastOrder.orderId, 5000);

        // Filter high-value orders (> 70) safely using Boolean() to keep TypeScript happy
        const highValueOrders = consumer.findMessages(
            (msg) => Boolean(msg.key?.startsWith(batchId)) && msg.value.amount > 70
        );

        expect(highValueOrders).toHaveLength(2);
    });
});