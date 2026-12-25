import "dotenv/config";

export const config = {
  port: Number(process.env.PORT ?? 3001),
  corsOrigin: process.env.CORS_ORIGIN ?? "http://localhost:5173",
  eventHubName: process.env.EVENTHUB_NAME ?? "olist-orders-events",
  eventHubSendConnectionString: (
    process.env.EVENTHUB_SEND_CONNECTION_STRING ?? ""
  ).trim(),
  simulateBatchSize: 10,
  searchEndpoint: (process.env.AZURE_SEARCH_ENDPOINT ?? "").trim(),
  searchIndexName: process.env.AZURE_SEARCH_INDEX ?? "olist-reviews-index",
  // Query keys can only read. Never put the admin key here.
  searchQueryKey: (process.env.AZURE_SEARCH_QUERY_KEY ?? "").trim(),
};
