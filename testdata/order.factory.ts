export interface OrderPayload {
  orderId: string;
  customerId: string;
  amount: number;
  currency: string;
  status: string;
  createdAt: string;
}

export function buildOrderPayload(overrides: Partial<OrderPayload> = {}): OrderPayload {
  const defaultOrderId = `order-${Date.now()}`;
  return {
    orderId: defaultOrderId,
    customerId: 'cust-123',
    amount: 100,
    currency: 'USD',
    status: 'pending',
    createdAt: new Date().toISOString(),
    ...overrides,
  };
}