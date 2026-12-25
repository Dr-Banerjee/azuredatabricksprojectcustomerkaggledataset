import { readFile, writeFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { orderEventSchema } from "../validation/schemas.js";
import type { OrderEvent } from "../types/orderEvent.js";

const dataDir = path.resolve(
  path.dirname(fileURLToPath(import.meta.url)),
  "../../data",
);
const sampleEventsPath = path.join(dataDir, "sample_events.jsonl");
const cursorPath = path.join(dataDir, ".simulate-cursor.json");

interface SimulateCursor {
  nextIndex: number;
}

async function readCursor(): Promise<SimulateCursor> {
  try {
    const raw = await readFile(cursorPath, "utf8");
    const parsed = JSON.parse(raw) as SimulateCursor;
    if (Number.isInteger(parsed.nextIndex) && parsed.nextIndex >= 0) {
      return parsed;
    }
  } catch {
    // First run or unreadable cursor: start from the beginning.
  }
  return { nextIndex: 0 };
}

async function writeCursor(cursor: SimulateCursor): Promise<void> {
  await writeFile(cursorPath, `${JSON.stringify(cursor, null, 2)}\n`, "utf8");
}

export async function loadSampleEvents(): Promise<OrderEvent[]> {
  const raw = await readFile(sampleEventsPath, "utf8");
  const lines = raw
    .split(/\r?\n/)
    .map((line) => line.trim())
    .filter((line) => line.length > 0);

  if (lines.length === 0) {
    throw new Error("sample_events.jsonl is empty.");
  }

  return lines.map((line, index) => {
    let parsed: unknown;
    try {
      parsed = JSON.parse(line) as unknown;
    } catch {
      throw new Error(`sample_events.jsonl line ${index + 1} is not valid JSON.`);
    }

    const result = orderEventSchema.safeParse(parsed);
    if (!result.success) {
      const firstIssue = result.error.issues[0];
      throw new Error(
        `sample_events.jsonl line ${index + 1} does not match the Event-JSON schema (${firstIssue?.path.join(".")}: ${firstIssue?.message}).`,
      );
    }

    return {
      ...result.data,
      customer_city: result.data.customer_city.toLowerCase(),
      customer_state: result.data.customer_state.toUpperCase(),
      order_status: result.data.order_status.toLowerCase(),
    };
  });
}

export async function peekNextSampleEvents(batchSize: number): Promise<{
  events: OrderEvent[];
  remaining: number;
  wrapped: boolean;
  nextIndex: number;
}> {
  const events = await loadSampleEvents();
  const cursor = await readCursor();
  const startIndex = cursor.nextIndex % events.length;
  const selected: OrderEvent[] = [];
  let wrapped = false;

  for (let offset = 0; offset < Math.min(batchSize, events.length); offset += 1) {
    const index = (startIndex + offset) % events.length;
    if (index < startIndex) {
      wrapped = true;
    }
    selected.push(events[index]!);
  }

  const nextIndex = (startIndex + selected.length) % events.length;

  return {
    events: selected,
    remaining: events.length - nextIndex,
    wrapped,
    nextIndex,
  };
}

export async function commitSampleCursor(nextIndex: number): Promise<void> {
  await writeCursor({ nextIndex });
}
