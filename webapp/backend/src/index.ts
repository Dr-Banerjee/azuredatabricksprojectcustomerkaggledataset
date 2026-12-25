import cors from "cors";
import express from "express";
import { config } from "./config.js";
import { ordersRouter } from "./routes/orders.js";
import { reviewsRouter } from "./routes/reviews.js";
import { closeProducer } from "./services/eventHubProducer.js";

const app = express();

app.use(
  cors({
    origin: config.corsOrigin,
  }),
);
app.use(express.json({ limit: "1mb" }));

app.get("/api/health", (_req, res) => {
  res.json({
    status: "ok",
    eventHubConfigured: config.eventHubSendConnectionString.length > 0,
    eventHubName: config.eventHubName,
    searchConfigured:
      config.searchEndpoint.length > 0 && config.searchQueryKey.length > 0,
  });
});

app.use("/api", ordersRouter);
app.use("/api", reviewsRouter);

app.use(
  (
    error: unknown,
    _req: express.Request,
    res: express.Response,
    _next: express.NextFunction,
  ) => {
    console.error(error);
    const message =
      error instanceof Error ? error.message : "Unexpected server error.";
    res.status(500).json({ error: message });
  },
);

const server = app.listen(config.port, () => {
  console.log(`Olist Event Hubs backend listening on http://localhost:${config.port}`);
});

async function shutdown(): Promise<void> {
  server.close();
  await closeProducer();
}

process.on("SIGINT", () => {
  void shutdown().finally(() => process.exit(0));
});
process.on("SIGTERM", () => {
  void shutdown().finally(() => process.exit(0));
});
