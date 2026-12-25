export const PAYMENT_TYPES = [
  "credit_card",
  "boleto",
  "voucher",
  "debit_card",
] as const;

export type PaymentType = (typeof PAYMENT_TYPES)[number];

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

export interface CreateOrderPaymentInput {
  payment_type: PaymentType;
  payment_installments: number;
  payment_value: number;
}

export interface CreateOrderRequest {
  customer_city: string;
  customer_state: string;
  order_status: string;
  items: Array<{
    product_category_en: string;
    price: number;
    freight_value: number;
  }>;
  payments: CreateOrderPaymentInput[];
  review: {
    review_score: number;
    review_comment_title: string;
    review_comment_message: string;
  };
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

export interface ApiErrorBody {
  error: string;
  details?: Array<{ path: string; message: string }>;
}
