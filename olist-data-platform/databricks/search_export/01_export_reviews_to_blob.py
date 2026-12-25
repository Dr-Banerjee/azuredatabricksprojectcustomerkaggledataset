# Databricks notebook source
# Exports reviews from Gold to the landing volume as JSON Lines, with one embedding per review.
# The Azure AI Search indexer reads these files, see tools/setup_search.py.
#
# Each run writes a full snapshot into a new folder and deletes the previous one.
# Afterwards, tools/setup_search.py rebuilds the index from the new files.

# COMMAND ----------

# MAGIC %pip install sentence-transformers==6.3.0 --extra-index-url https://download.pytorch.org/whl/cpu

# COMMAND ----------

# Makes the package installed above visible to the rest of the notebook
dbutils.library.restartPython()

# COMMAND ----------

import json
import os
import shutil
import time

from pyspark.sql.functions import coalesce, col, date_format, lit, to_utc_timestamp
from sentence_transformers import SentenceTransformer

# COMMAND ----------

SOURCE_TABLE = "olist.gold_pl.reviews_for_search"
EMBEDDING_MODEL = "intfloat/multilingual-e5-small"

# The volume maps to the landing container, so the indexer finds the files under this folder
EXPORT_DIR = "/Volumes/olist/raw/landing/search_export"

# Reviews per file. Keeps every file well below the 16 MB limit of the Free tier.
REVIEWS_PER_FILE = 250
EMBED_BATCH_SIZE = 64

# Web app reviews get IDs like "rev-live-...". Everything else counts as historical,
# including the sample events with "rev-sim-..." IDs.
LIVE_ID_PREFIX = "rev-live-"

# The Free tier only has 50 MB, so historical reviews are capped.
# Web app reviews are always exported and don't count towards the cap.
dbutils.widgets.text("max_historical_reviews", "500")
MAX_HISTORICAL_REVIEWS = int(dbutils.widgets.get("max_historical_reviews"))

# COMMAND ----------

# Newest historical reviews first, review_id decides when dates are equal
reviews_df = spark.table(SOURCE_TABLE).select(
    "review_id",
    "order_id",
    "product_id",
    "product_category_en",
    "review_score",
    "review_full_text",
    "review_creation_date",
)

live_df = reviews_df.filter(col("review_id").startswith(LIVE_ID_PREFIX))
historical_df = (
    reviews_df.filter(~col("review_id").startswith(LIVE_ID_PREFIX))
    .orderBy(col("review_creation_date").desc_nulls_last(), col("review_id"))
    .limit(MAX_HISTORICAL_REVIEWS)
)

# collect() loads the rows into Python memory, which is fine for a few thousand reviews
rows = (
    live_df.unionByName(historical_df)
    # The indexer expects dates like 2018-05-01T10:00:00Z.
    # The Z means UTC, so the value is converted first.
    .withColumn(
        "review_creation_date",
        date_format(
            to_utc_timestamp(
                col("review_creation_date"), spark.conf.get("spark.sql.session.timeZone")
            ),
            "yyyy-MM-dd'T'HH:mm:ss'Z'",
        ),
    )
    .withColumn("product_category_en", coalesce(col("product_category_en"), lit("unknown")))
    .collect()
)

print(f"Live reviews:       {live_df.count()}")
print(f"Reviews to export:  {len(rows)}")

# An empty export would make the indexer remove every document
if not rows:
    raise ValueError(f"{SOURCE_TABLE} returned no reviews. Export stopped.")

# COMMAND ----------

# The model turns each review into 384 numbers. Similar meaning gives similar numbers,
# also across languages, so a German query can find a Portuguese review.
# E5 models expect "passage: " before documents and "query: " before search queries.

model = SentenceTransformer(EMBEDDING_MODEL, device="cpu")
vectors = model.encode(
    [f"passage: {row.review_full_text}" for row in rows],
    batch_size=EMBED_BATCH_SIZE,
    normalize_embeddings=True,
    show_progress_bar=False,
)

# COMMAND ----------

# Write to a new folder first. The old export stays in place until the new one is complete.
run_dir = f"{EXPORT_DIR}/run_{int(time.time())}"
os.makedirs(run_dir, exist_ok=True)

for file_number, start in enumerate(range(0, len(rows), REVIEWS_PER_FILE)):
    batch = rows[start : start + REVIEWS_PER_FILE]
    batch_vectors = vectors[start : start + REVIEWS_PER_FILE]

    # One JSON object per line, the indexer reads this with parsingMode "jsonLines"
    with open(f"{run_dir}/reviews_{file_number:04d}.jsonl", "w", encoding="utf-8") as file:
        for row, vector in zip(batch, batch_vectors):
            document = {
                "review_id": row.review_id,
                "order_id": row.order_id,
                "product_id": row.product_id,
                "product_category_en": row.product_category_en,
                "review_score": row.review_score,
                "review_creation_date": row.review_creation_date,
                "review_full_text": row.review_full_text,
                # tolist() gives plain floats, numpy numbers are not JSON serializable
                "content_vector": vector.tolist(),
            }
            file.write(json.dumps(document, ensure_ascii=False) + "\n")

# COMMAND ----------

# Delete the previous export. The next indexer run removes its documents from the index.
for entry in os.listdir(EXPORT_DIR):
    path = os.path.join(EXPORT_DIR, entry)
    if path != run_dir:
        shutil.rmtree(path) if os.path.isdir(path) else os.remove(path)

exported_files = sorted(os.listdir(run_dir))
print(f"Export folder: {run_dir}")
print(f"Files:         {len(exported_files)}")
print(f"Reviews:       {len(rows)}")
