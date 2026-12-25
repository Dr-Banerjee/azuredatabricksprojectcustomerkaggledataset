import { Router } from "express";
import { config } from "../config.js";
import { formToOrderEvent } from "../mappers/formToEvent.js";
import {
  EventHubNotConfiguredError,
  sendOrderEvents,
} from "../services/eventHubProducer.js";
import {
  commitSampleCursor,
  peekNextSampleEvents,
} from "../services/sampleEvents.js";
import {
  createOrderRequestSchema,
  formatZodIssues,
  orderEventSchema,
} from "../validation/schemas.js";
import type {
  CreateOrderResponse,
  SimulateOrdersResponse,
} from "../types/orderEvent.js";

export const ordersRouter = Router();

ordersRouter.post("/orders", async (req, res) => {
  const parsed = createOrderRequestSchema.safeParse(req.body);
  if (!parsed.success) {
    res.status(400).json({
      error: "Order does not match the Event-JSON contract.",
      details: formatZodIssues(parsed.error),
    });
    return;
  }

  const event = formToOrderEvent(parsed.data);
  const eventCheck = orderEventSchema.safeParse(event);
  if (!eventCheck.success) {
    res.status(500).json({
      error: "Mapped event failed the Event-JSON schema.",
      details: formatZodIssues(eventCheck.error),
    });
    return;
  }

  try {
    await sendOrderEvents([eventCheck.data]);
  } catch (error) {
    if (error instanceof EventHubNotConfiguredError) {
      res.status(503).json({ error: error.message });
      return;
    }
    throw error;
  }

  const body: CreateOrderResponse = { event: eventCheck.data };
  res.status(201).json(body);
});

ordersRouter.post("/simulate", async (_req, res) => {
  const batch = await peekNextSampleEvents(config.simulateBatchSize);

  try {
    await sendOrderEvents(batch.events);
  } catch (error) {
    if (error instanceof EventHubNotConfiguredError) {
      res.status(503).json({ error: error.message });
      return;
    }
    throw error;
  }

  await commitSampleCursor(batch.nextIndex);

  const body: SimulateOrdersResponse = {
    sent_count: batch.events.length,
    event_ids: batch.events.map((event) => event.event_id),
    remaining: batch.remaining,
    wrapped: batch.wrapped,
  };
  res.status(200).json(body);
});
