export const PAYMENT_TYPES = [
  "credit_card",
  "boleto",
  "voucher",
  "debit_card",
] as const;

export type PaymentType = (typeof PAYMENT_TYPES)[number];

export const ORDER_STATUSES = [
  "created",
  "approved",
  "invoiced",
  "processing",
  "shipped",
  "delivered",
  "unavailable",
  "canceled",
] as const;

export type OrderStatus = (typeof ORDER_STATUSES)[number];

export interface OrderItem {
  order_item_id: number;
  product_id: string;
  product_category_en: string;
  seller_id: string;
  price: number;
  freight_value: number;
}

export interface OrderPayment {
  payment_sequential: number;
  payment_type: PaymentType;
  payment_installments: number;
  payment_value: number;
}

export interface OrderReview {
  review_id: string;
  review_score: number;
  review_comment_title: string;
  review_comment_message: string;
}

/** Canonical Event-JSON from plan section 5.2. One object = one order. */
export interface OrderEvent {
  event_id: string;
  event_timestamp: string;
  order_id: string;
  customer_id: string;
  customer_city: string;
  customer_state: string;
  order_status: string;
  items: OrderItem[];
  payments: OrderPayment[];
  review: OrderReview | null;
}

export interface CreateOrderItemInput {
  order_item_id?: number;
  product_id?: string;
  product_category_en: string;
  seller_id?: string;
  price: number;
  freight_value: number;
}

export interface CreateOrderPaymentInput {
  payment_sequential?: number;
  payment_type: PaymentType;
  payment_installments: number;
  payment_value: number;
}

export interface CreateOrderReviewInput {
  review_id?: string;
  review_score: number;
  review_comment_title: string;
  review_comment_message: string;
}

/** Form payload from the React app. Field names match the 5.2 schema. */
export interface CreateOrderRequest {
  order_id?: string;
  customer_id?: string;
  customer_city: string;
  customer_state: string;
  order_status?: string;
  items: CreateOrderItemInput[];
  payments: CreateOrderPaymentInput[];
  review: CreateOrderReviewInput;
}

export interface CreateOrderResponse {
  event: OrderEvent;
}

export interface SimulateOrdersResponse {
  sent_count: number;
  event_ids: string[];
  remaining: number;
  wrapped: boolean;
}
