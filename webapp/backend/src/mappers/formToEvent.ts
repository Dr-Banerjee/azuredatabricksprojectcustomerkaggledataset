import { randomUUID } from "node:crypto";
import type {
  CreateOrderRequest,
  OrderEvent,
} from "../types/orderEvent.js";

function utcTimestamp(date = new Date()): string {
  return date.toISOString().replace(/\.\d{3}Z$/, "Z");
}

function liveId(prefix: string): string {
  return `${prefix}-${randomUUID().slice(0, 8)}`;
}

export function formToOrderEvent(input: CreateOrderRequest): OrderEvent {
  const orderId = input.order_id ?? liveId("ord-live");
  const customerId = input.customer_id ?? liveId("cust-live");

  return {
    event_id: randomUUID(),
    event_timestamp: utcTimestamp(),
    order_id: orderId,
    customer_id: customerId,
    customer_city: input.customer_city.trim().toLowerCase(),
    customer_state: input.customer_state.trim().toUpperCase(),
    order_status: (input.order_status ?? "delivered").trim().toLowerCase(),
    items: input.items.map((item, index) => ({
      order_item_id: item.order_item_id ?? index + 1,
      product_id: item.product_id ?? liveId("prod-live"),
      product_category_en: item.product_category_en.trim().toLowerCase(),
      seller_id: item.seller_id ?? liveId("seller-live"),
      price: Number(item.price.toFixed(2)),
      freight_value: Number(item.freight_value.toFixed(2)),
    })),
    payments: input.payments.map((payment, index) => ({
      payment_sequential: payment.payment_sequential ?? index + 1,
      payment_type: payment.payment_type,
      payment_installments: payment.payment_installments,
      payment_value: Number(payment.payment_value.toFixed(2)),
    })),
    review: {
      review_id: input.review.review_id ?? liveId("rev-live"),
      review_score: input.review.review_score,
      review_comment_title: input.review.review_comment_title.trim(),
      review_comment_message: input.review.review_comment_message.trim(),
    },
  };
}
