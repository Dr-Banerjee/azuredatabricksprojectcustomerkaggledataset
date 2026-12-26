# Olist Data Platform

End-to-end lakehouse for the Brazilian Olist e-commerce dataset. Historical CSVs and live web-app orders land in Azure, a Lakeflow Declarative Pipeline builds Bronze, Silver, and Gold, and Azure AI Search makes review text searchable across languages.

The pipeline is triggered, not continuous. One update reads new files and Event Hubs offsets, appends Bronze and Silver, upserts Gold, then stops.

## Architecture

```text
Historical CSVs (Kaggle)
        │
        ▼
ADLS Gen2  landing  ── Unity Catalog volume olist.raw.landing
        │
        ▼
Lakeflow pipeline  pl_olist_lakehouse
  Bronze  olist.bronze_pl     append-only streaming tables
  Silver  olist.silver_pl     append-only OBT snapshot log
  Gold    olist.gold_pl       AUTO CDC SCD Type 1 current state
        │
        ├── Databricks SQL / BI on the star schema
        │
        └── Export notebook: reviews_for_search + embeddings
                  │
                  ▼
         landing/search_export/run_<time>/*.jsonl
                  │
                  ▼
         Azure AI Search indexer  olist-reviews-indexer
                  │
                  ▼
         Web app search  (query key, read only)

Live path:
React web app → Express backend → Event Hubs olist-orders-events
                                      │
                                      └── Bronze stream_order_events
```

Azure resources used by this project:

| Resource | Name |
|---|---|
| Resource group | `<resource-group>` |
| Databricks workspace | `<databricks-workspace>` |
| Key Vault | `<key-vault>` |
| Event Hubs | `<eventhubs-namespace>` / `olist-orders-events` |
| AI Search | `<search-service>` |
| Unity Catalog | `olist` with schemas `raw`, `bronze_pl`, `silver_pl`, `gold_pl` |

## Design decisions

### One Lakeflow pipeline for Bronze, Silver, and Gold

Bronze, Silver, and Gold are declared in `bronze.py`, `silver.py`, and `gold.py` and run as a single pipeline, `pl_olist_lakehouse`.

A declarative pipeline owns table types, checkpoints, and lineage. The earlier design used separate MERGE notebooks per layer. That split made it easy for Silver and Gold to drift, and it forced every notebook to manage its own incremental logic. One pipeline update now moves a new Event Hubs order from raw JSON to the star schema and to `reviews_for_search`.

The pipeline is **triggered**. Each run processes what is new, then stops. That matches the development workflow: send an order, run the job, inspect Gold. Continuous streaming would keep compute alive between tests.

### Bronze is streaming and append-only

Every Bronze table is a streaming table:

- Nine historical tables (`orders`, `order_items`, `order_payments`, `order_reviews`, `customers`, `products`, `sellers`, `geolocation`, `category_translation`) are ingested with Auto Loader from `/Volumes/olist/raw/landing/historical`.
- `stream_order_events` reads Event Hubs through the Kafka endpoint.

Bronze keeps the raw landing shape plus ingestion metadata (`_ingested_at`, `_source_file`, `_ingestion_source`). Cleaning, typing, and joins happen in Silver.

**Why streaming.** Auto Loader and the Kafka reader are streaming sources. A streaming table records which files and offsets have already been consumed, so the next triggered update only appends new data.

**Why append-only.** Bronze is the replayable landing zone. Historical CSVs and live events are facts about what arrived, not the current business state. Rewriting or merging Bronze would destroy that history and force later layers to re-read cleaned data. If Silver rules change, Bronze can be reprocessed from the same landed rows.

Invalid values are not dropped in Bronze. Filtering belongs in Silver, where the business rules live.

### Silver is one append-only OBT snapshot log

Silver has a single table: `olist.silver_pl.obt_order_items`.

Each row is an **order-item snapshot** at grain `(order_id, order_item_id)`, with columns for customer, product, seller, payments, review, delivery metrics, and order totals. Historical rows are filled from the joined source tables. Live rows contain what the event contains, and every other column is `NULL`. Duplicate keys are allowed. The current state of an item is not stored in Silver.

Two flows write the table:

- `obt_order_items_historical` (`once=True`) backfills historical Bronze once.
- `obt_order_items_stream` appends one snapshot per item for every new Event Hubs order.

**Why a One Big Table.** Gold needs a self-contained CDC feed. If Silver stored separate entity tables, a late payment or review would require Gold to re-join history. With one wide row per item, Gold only has to combine rows that share a key.

**Why append-only.** New events do not rewrite earlier Silver rows. Historical items are cleaned and deduplicated once. A later live event for the same order appends a new snapshot. That keeps Silver cheap to update and gives Gold a sequenced change log.

**Why live events are not joined to historical data.** Those joins would read and deduplicate the historical tables again whenever new events arrive, even for a single order. Without them, the work per update depends only on the number of new events. Values the event does not contain are written as `NULL`, and Gold keeps the existing value for that key.

Silver rules that matter downstream:

- Invalid rows are filtered out. There are no quarantine tables. This project is a lakehouse demo, not an operations platform that needs a reject store.
- Payments are pivoted to four types: `credit_card`, `boleto`, `voucher`, `debit_card`.
- Historical snapshots fill missing payment amounts with `0.00`.
- Live events without payments leave those columns `NULL`, so Gold CDC can keep the previous amounts.
- For each `order_id`, the review with the newest `review_creation_date` wins.
- Live events have no delivery dates, so `delivery_time_days`, `estimated_vs_actual_days`, and `is_delayed` are `NULL`.
- The event timestamp is used as the purchase date. A live event for an existing order therefore replaces its original purchase date in Gold. The web form always creates new orders, so this only affects direct API calls with an existing `order_id`.
- CDC sequence columns: `_source_rank` (`0` historical, `1` stream), `_cdc_ts`, `event_id`.

### Gold tables are AUTO CDC SCD Type 1

Gold reads `olist.silver_pl.obt_order_items` as a stream and keeps **current state**:

| Table | Grain | Role |
|---|---|---|
| `dim_customer` | `customer_id` | Current customer |
| `dim_product` | `product_id` | Current product |
| `dim_seller` | `seller_id` | Current seller |
| `fact_order_items` | `(order_id, order_item_id)` | Current item facts |
| `fact_orders` | `order_id` | Current order facts, including payments |
| `reviews_for_search` | `review_id` | Current text reviews for search |
| `dim_date` | `date_key` | Generated calendar, materialized view |

SCD Type 1 overwrites the previous row for the same key. The star schema answers “what is true now?”: current order status, current review, current payment totals. Type 2 history would keep every status change as a new dimension or fact version. That is useful for slowly changing attributes over years. Here the interesting history already lives in the Silver snapshot log, and the serving layer needs one row per business key.

CDC settings:

- Sequence: `STRUCT(_source_rank, _cdc_ts, event_id)`. Stream rows outrank historical rows. Later timestamps win. `event_id` breaks remaining ties.
- `ignore_null_updates=True`. `NULL` columns in a live row, such as product weight or missing payments, do not wipe existing values.
- Surrogate keys are `sha2(..., 256)` of the business key, computed in the CDC feed.
- Sequence columns are excluded from the stored Gold tables.

`fact_orders` exists so payment amounts are not summed once per item. Order-level totals come from the OBT snapshot, not from aggregating `fact_order_items`.

`dim_date` stays a materialized view. It is generated from a date range, not from arriving events, so CDC would add nothing.

After the first deploy of these table types, run a **full refresh**. Later updates are incremental.

### Deduplication happens in two places

| Data | Where | How | Which row wins |
|---|---|---|---|
| Historical CSVs | Silver, before the joins | `_dedup_latest` in `silver.py` | Most recently ingested row per business key |
| Live events | Gold | AUTO CDC in `gold.py` | Highest `(_source_rank, _cdc_ts, event_id)` per key |

Bronze never deduplicates. It keeps every row and event as it arrived.

**Why historical data is deduplicated before the joins.** A duplicate order or customer would multiply the item rows, and a duplicate payment would inflate the order total.

**Why live events are not deduplicated in Silver.** Silver is an append-only log, so a repeated or updated order adds new snapshots. Gold reduces them to one current row per key. If the same event is sent twice, Silver holds it twice and Gold holds it once.

Historical rows pass through AUTO CDC as well, so a live event for a historical order replaces the older values. `NULL` values do not overwrite existing ones.

Known limitation: rows ingested in the same batch can share the same `_ingested_at`. If their keys are also equal, the row that is kept is arbitrary.

### Unity Catalog, volumes, and two storage containers

Managed pipeline tables live in catalog `olist`. Files stay in ADLS Gen2 containers `landing` and `lakehouse`. Databricks reads landing through the volume `/Volumes/olist/raw/landing`. There are no DBFS mounts.

Isolated schemas `bronze_pl`, `silver_pl`, and `gold_pl` keep this pipeline’s tables apart from any older notebook tables.

Secrets stay out of code. Databricks reads Key Vault through scope `olist-kv-scope`. The web app reads local `webapp/backend/.env`.

### Pull indexing for search

Databricks writes JSON Lines files. Azure AI Search pulls them with an indexer and a managed identity. The pipeline never needs a Search admin key.

Each export writes a full snapshot into a new `run_<time>` folder, then deletes the previous folder. `tools/setup_search.py` then rebuilds the index. Rebuild is required because a JSON Lines file holds many documents, and the indexer cannot delete a single document from such a file. A few thousand documents rebuild in well under a minute. Gold column `is_indexed` is unused.

Reviews are embedded in the export notebook with `intfloat/multilingual-e5-small` (384 dimensions, prefix `passage:`). The backend embeds the query with the same model as ONNX (`Xenova/multilingual-e5-small`, prefix `query:`). A German or English query can therefore match a Portuguese review.

The Free Search tier has 50 MB. Historical reviews are capped (`max_historical_reviews`, default 500). Web-app reviews (`rev-live-`) are always exported and do not count toward the cap.

The Search admin key stays in Key Vault and is read only by `setup_search.py`. The web app uses a query key.

## Repository layout

```text
olist-data-platform/
├── README.md
├── olist-azure-databricks-implementierungsplan.md
├── olist-data-platform/databricks/
│   ├── 00_setup/
│   │   ├── 01_ingest_kaggle_olist.py
│   │   └── 02_split_historical_and_stream.py
│   ├── pipelines/
│   │   ├── 00_create_pipeline_schemas.sql
│   │   ├── validate_pipeline.py
│   │   └── olist_lakehouse/
│   │       ├── bronze.py
│   │       ├── silver.py
│   │       └── gold.py
│   └── search_export/
│       └── 01_export_reviews_to_blob.py
├── tools/
│   ├── setup_search.py
│   └── requirements.txt
└── webapp/
    ├── backend/
    └── frontend/
```

The German implementation plan is the step-by-step Azure checklist. This README is the architecture and run guide.

## Run guide

### Prerequisites

- Azure resources above, Unity Catalog, and volume `olist.raw.landing`
- Historical CSVs in `/Volumes/olist/raw/landing/historical`, see [Historical data](#historical-data-one-time-setup)
- Pipeline schemas from `00_create_pipeline_schemas.sql`
- Key Vault secrets for the Kaggle API token, Event Hubs listen, and the Search admin key
- Node.js 24+, Python 3, Azure CLI (`az login`)
- Search service identity enabled, with **Storage Blob Data Reader** on the storage account

### Historical data (one-time setup)

Run these notebooks once in Databricks, before the first pipeline update. The pipeline reads the resulting files and never contacts Kaggle.

1. `01_ingest_kaggle_olist` downloads the nine CSVs to `/Volumes/olist/raw/landing/kaggle_full`. The Kaggle token is read from scope `olist-kv-scope`. The widget `kaggle_secret_key` sets the secret name, default `kaggle-api-token`.
2. `02_split_historical_and_stream` splits the orders at `2018-05-01`. Earlier orders go to `historical/<table>/`. Later orders become JSON events in `stream_simulation/sample_events.jsonl` for the web app simulator.

The second notebook stops if `historical/` already contains data. Rewriting the files would make Auto Loader append every historical row to Bronze again.

### Pipeline

In Databricks, pipeline `pl_olist_lakehouse`:

- Mode: Triggered
- Compute: Serverless
- Default catalog / schema: `olist` / `bronze_pl`
- Sources: `bronze.py`, `silver.py`, `gold.py`
- Configuration (required): `olist.eh.namespace` = `<eventhubs-namespace>`, without `.servicebus.windows.net`

Run an update after new landing files or web-app orders. After the first deploy of the current table types, run a full refresh.

Validate with `validate_pipeline.py`:

- Gold `fact_order_items` count equals distinct `(order_id, order_item_id)` in the Silver OBT log
- Gold CDC keys are unique
- A live order appears in Gold facts and reviews

Silver may contain more rows than Gold after repeated events for the same order. That is expected: Silver is the log, Gold is current state.

### Job

Job `job_olist_end_to_end` runs the Databricks half of the chain:

1. Triggered update of `pl_olist_lakehouse`
2. Notebook `01_export_reviews_to_blob`, only if the pipeline succeeded, with parameter `max_historical_reviews`

Failure email is enabled. The schedule stays paused in development; start the job by hand.

After the job, rebuild the search index locally. The job writes files. It does not own the Search admin key.

### Search export and index

```powershell
pip install -r tools/requirements.txt
python tools/setup_search.py `
  --search-endpoint "https://<search-service>.search.windows.net" `
  --key-vault-url "https://<key-vault>.vault.azure.net" `
  --resource-group "<resource-group>" `
  --storage-account "<storage-account>" `
  --subscription-id "<subscription-id>"
```

A successful run prints `Last run: success`, `Failed: 0`, and a document count that matches the export. Keep index storage under 50 MB.

### Web app

```powershell
cd webapp/backend
copy .env.example .env
```

Set `EVENTHUB_SEND_CONNECTION_STRING`, `AZURE_SEARCH_ENDPOINT`, and `AZURE_SEARCH_QUERY_KEY`. Never commit `.env`. Never put the Search admin key in the web app.

```powershell
cd webapp/backend
npm install
npm run dev
```

```powershell
cd webapp/frontend
npm install
npm run dev
```

Open [http://localhost:5173](http://localhost:5173). The backend listens on port 3001. `GET /api/health` should show `eventHubConfigured` and `searchConfigured`.

Useful endpoints:

- `POST /api/orders` — send one live order
- `POST /api/simulate` — send the next sample events
- `POST /api/reviews/search` — vector or hybrid review search

Live IDs use prefixes `ord-live-`, `cust-live-`, `prod-live-`, `seller-live-`, `rev-live-`.

### End-to-end path for a new review

1. Submit an order with a review in the web app.
2. Run `job_olist_end_to_end`.
3. Confirm the order in `olist.gold_pl.reviews_for_search`.
4. Run `tools/setup_search.py`.
5. Search for the review text in the web app.

The first search is slower because the backend loads the embedding model.
