# Olist web app (Phase 5.3 + 5.4)

Backend and frontend publish live orders to Azure Event Hubs using the Event-JSON schema from plan section 5.2.

## Backend

```bash
cd webapp/backend
copy .env.example .env
```

Put the Send-only Event Hubs connection string into `.env` as `EVENTHUB_SEND_CONNECTION_STRING`. Never commit `.env`.

```bash
npm install
npm run dev
```

Endpoints:

- `POST /api/orders` validates a form order, maps it to Event-JSON, and sends it to `olist-orders-events`.
- `POST /api/simulate` sends the next 10 events from `data/sample_events.jsonl`.

## Frontend

```bash
cd webapp/frontend
npm install
npm run dev
```

Open `http://localhost:5173`. The Vite dev server proxies `/api` to the backend.
