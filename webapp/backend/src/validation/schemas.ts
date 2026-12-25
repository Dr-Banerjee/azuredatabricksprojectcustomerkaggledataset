import { z } from "zod";
import { ORDER_STATUSES, PAYMENT_TYPES } from "../types/orderEvent.js";

const money = z.number().finite().nonnegative();

export const orderItemSchema = z.object({
  order_item_id: z.number().int().positive(),
  product_id: z.string().trim().min(1),
  product_category_en: z.string().trim().min(1),
  seller_id: z.string().trim().min(1),
  price: money,
  freight_value: money,
});

export const orderPaymentSchema = z.object({
  payment_sequential: z.number().int().positive(),
  payment_type: z.enum(PAYMENT_TYPES),
  payment_installments: z.number().int().positive(),
  payment_value: money,
});

export const orderReviewSchema = z.object({
  review_id: z.string().trim().min(1),
  review_score: z.number().int().min(1).max(5),
  review_comment_title: z.string(),
  review_comment_message: z.string(),
});

export const orderEventSchema = z.object({
  event_id: z.uuid(),
  event_timestamp: z.iso.datetime({ offset: true }),
  order_id: z.string().trim().min(1),
  customer_id: z.string().trim().min(1),
  customer_city: z.string().trim().min(1),
  customer_state: z
    .string()
    .trim()
    .length(2)
    .regex(/^[A-Za-z]{2}$/),
  order_status: z.string().trim().min(1),
  items: z.array(orderItemSchema).min(1),
  payments: z.array(orderPaymentSchema).min(1),
  review: orderReviewSchema.nullable(),
});

export const createOrderRequestSchema = z.object({
  order_id: z.string().trim().min(1).optional(),
  customer_id: z.string().trim().min(1).optional(),
  customer_city: z.string().trim().min(1),
  customer_state: z
    .string()
    .trim()
    .length(2)
    .regex(/^[A-Za-z]{2}$/),
  order_status: z.enum(ORDER_STATUSES).optional(),
  items: z
    .array(
      z.object({
        order_item_id: z.number().int().positive().optional(),
        product_id: z.string().trim().min(1).optional(),
        product_category_en: z.string().trim().min(1),
        seller_id: z.string().trim().min(1).optional(),
        price: money,
        freight_value: money,
      }),
    )
    .min(1),
  payments: z
    .array(
      z.object({
        payment_sequential: z.number().int().positive().optional(),
        payment_type: z.enum(PAYMENT_TYPES),
        payment_installments: z.number().int().positive(),
        payment_value: money,
      }),
    )
    .min(1),
  review: z.object({
    review_id: z.string().trim().min(1).optional(),
    review_score: z.number().int().min(1).max(5),
    review_comment_title: z.string(),
    review_comment_message: z.string(),
  }),
});

export function formatZodIssues(error: z.ZodError): Array<{
  path: string;
  message: string;
}> {
  return error.issues.map((issue) => ({
    path: issue.path.join("."),
    message: issue.message,
  }));
}
