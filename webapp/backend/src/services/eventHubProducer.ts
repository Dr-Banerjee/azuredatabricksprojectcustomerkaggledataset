import { EventHubProducerClient } from "@azure/event-hubs";
import { config } from "../config.js";
import type { OrderEvent } from "../types/orderEvent.js";

export class EventHubNotConfiguredError extends Error {
  constructor() {
    super(
      "EVENTHUB_SEND_CONNECTION_STRING is missing. Copy webapp/backend/.env.example to .env and paste the Send connection string.",
    );
    this.name = "EventHubNotConfiguredError";
  }
}

let producer: EventHubProducerClient | undefined;

function createProducer(): EventHubProducerClient {
  const connectionString = config.eventHubSendConnectionString;
  if (!connectionString) {
    throw new EventHubNotConfiguredError();
  }

  if (connectionString.includes("EntityPath=")) {
    return new EventHubProducerClient(connectionString);
  }

  return new EventHubProducerClient(connectionString, config.eventHubName);
}

function getProducer(): EventHubProducerClient {
  producer ??= createProducer();
  return producer;
}

export async function sendOrderEvents(events: OrderEvent[]): Promise<void> {
  if (events.length === 0) {
    return;
  }

  const client = getProducer();
  let batch = await client.createBatch();

  for (const event of events) {
    const payload = {
      body: event,
      contentType: "application/json",
    };

    if (batch.tryAdd(payload)) {
      continue;
    }

    if (batch.count === 0) {
      throw new Error(`Event ${event.event_id} is too large for Event Hubs.`);
    }

    await client.sendBatch(batch);
    batch = await client.createBatch();

    if (!batch.tryAdd(payload)) {
      throw new Error(`Event ${event.event_id} is too large for Event Hubs.`);
    }
  }

  if (batch.count > 0) {
    await client.sendBatch(batch);
  }
}

export async function closeProducer(): Promise<void> {
  if (!producer) {
    return;
  }

  await producer.close();
  producer = undefined;
}
