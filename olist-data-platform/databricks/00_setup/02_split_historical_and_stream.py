# Databricks notebook source
# Splits the raw Olist dataset by order_purchase_timestamp:
#   before 2018-05-01   historical/<table>/ as CSV, read by bronze.py
#   from 2018-05-01     stream_simulation/sample_events.jsonl, one JSON event per order
#
# Run once during setup, after 01_ingest_kaggle_olist.

# COMMAND ----------

import os

from pyspark.sql import Window
from pyspark.sql.functions import (
    array_sort,
    coalesce,
    col,
    collect_list,
    date_format,
    expr,
    greatest,
    lit,
    lower,
    row_number,
    struct,
    to_json,
    to_timestamp,
    trim,
)

SOURCE_DIR = "/Volumes/olist/raw/landing/kaggle_full"
HISTORICAL_DIR = "/Volumes/olist/raw/landing/historical"
STREAM_DIR = "/Volumes/olist/raw/landing/stream_simulation"
STREAM_JSONL_PATH = f"{STREAM_DIR}/sample_events.jsonl"
STREAM_TMP_DIR = f"{STREAM_DIR}/_tmp_sample_events"
CUTOFF_DATE = "2018-05-01"
VALID_PAYMENT_TYPES = ["credit_card", "boleto", "voucher", "debit_card"]

SOURCE_FILES = {
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "order_reviews": "olist_order_reviews_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}

# COMMAND ----------

# Rewriting the CSVs creates new file names. Auto Loader would treat them as new files
# and append every historical row to Bronze again.
dbutils.widgets.dropdown("overwrite", "false", ["false", "true"])
if (
    dbutils.widgets.get("overwrite") != "true"
    and os.path.isdir(HISTORICAL_DIR)
    and os.listdir(HISTORICAL_DIR)
):
    raise RuntimeError(
        f"{HISTORICAL_DIR} already contains data. Set overwrite=true only if Bronze will be rebuilt."
    )

missing_files = sorted(set(SOURCE_FILES.values()) - set(os.listdir(SOURCE_DIR)))
if missing_files:
    raise FileNotFoundError(f"Missing in {SOURCE_DIR}: {missing_files}")

# COMMAND ----------


def read_csv(path):
    return (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .option("multiLine", True)
        .option("escape", '"')
        .csv(path)
    )


def read_source(table_name):
    return read_csv(f"{SOURCE_DIR}/{SOURCE_FILES[table_name]}")


def write_historical(dataframe, table_name):
    # Same escape character as the Bronze reader, so quotes inside review texts survive
    (
        dataframe.write.mode("overwrite")
        .option("header", True)
        .option("escape", '"')
        .csv(f"{HISTORICAL_DIR}/{table_name}")
    )


# COMMAND ----------

source = {table_name: read_source(table_name) for table_name in SOURCE_FILES}

purchase_time = to_timestamp(col("order_purchase_timestamp"), "yyyy-MM-dd HH:mm:ss")
cutoff = to_timestamp(lit(CUTOFF_DATE), "yyyy-MM-dd")

historical_orders_df = source["orders"].filter(purchase_time < cutoff)
stream_orders_df = source["orders"].filter(purchase_time >= cutoff)
historical_ids_df = historical_orders_df.select("order_id").distinct()
stream_ids_df = stream_orders_df.select("order_id").distinct()

print(f"Historical orders (before {CUTOFF_DATE}): {historical_orders_df.count()}")
print(f"Streaming orders (from {CUTOFF_DATE}):    {stream_orders_df.count()}")

# COMMAND ----------

# Master data is written in full, transactions only for historical orders
for table_name in ["customers", "products", "sellers", "geolocation", "category_translation"]:
    write_historical(source[table_name], table_name)

write_historical(historical_orders_df, "orders")
for table_name in ["order_items", "order_payments", "order_reviews"]:
    write_historical(source[table_name].join(historical_ids_df, on="order_id"), table_name)

# COMMAND ----------

# The events must match orderEventSchema in webapp/backend/src/validation/schemas.ts

categories_df = (
    source["products"]
    .join(source["category_translation"], on="product_category_name", how="left")
    .select("product_id", col("product_category_name_english").alias("product_category_en"))
)

items_df = (
    source["order_items"]
    .join(stream_ids_df, on="order_id")
    .join(categories_df, on="product_id", how="left")
    .groupBy("order_id")
    .agg(
        array_sort(
            collect_list(
                struct(
                    col("order_item_id").cast("int").alias("order_item_id"),
                    col("product_id"),
                    coalesce(col("product_category_en"), lit("unknown")).alias(
                        "product_category_en"
                    ),
                    col("seller_id"),
                    col("price").cast("double").alias("price"),
                    col("freight_value").cast("double").alias("freight_value"),
                )
            )
        ).alias("items")
    )
)

payments_df = (
    source["order_payments"]
    .join(stream_ids_df, on="order_id")
    .withColumn("payment_type", lower(trim(col("payment_type"))))
    .filter(col("payment_type").isin(*VALID_PAYMENT_TYPES))
    .groupBy("order_id")
    .agg(
        array_sort(
            collect_list(
                struct(
                    col("payment_sequential").cast("int").alias("payment_sequential"),
                    col("payment_type"),
                    # A few source rows have 0 installments, the schema needs at least 1
                    greatest(col("payment_installments").cast("int"), lit(1)).alias(
                        "payment_installments"
                    ),
                    col("payment_value").cast("double").alias("payment_value"),
                )
            )
        ).alias("payments")
    )
)

latest_review = Window.partitionBy("order_id").orderBy(
    col("review_answer_timestamp").desc_nulls_last(),
    col("review_creation_date").desc_nulls_last(),
    col("review_id").desc(),
)

reviews_df = (
    source["order_reviews"]
    .join(stream_ids_df, on="order_id")
    .filter(col("review_score").isin("1", "2", "3", "4", "5"))
    .withColumn("review_rank", row_number().over(latest_review))
    .filter(col("review_rank") == 1)
    .select(
        "order_id",
        struct(
            col("review_id"),
            col("review_score").cast("int").alias("review_score"),
            # The schema expects text, so a missing title or message becomes ""
            coalesce(trim(col("review_comment_title")), lit("")).alias("review_comment_title"),
            coalesce(trim(col("review_comment_message")), lit("")).alias("review_comment_message"),
        ).alias("review"),
    )
)

# Inner joins: the schema needs at least one item and one payment. The review may be null.
events_df = (
    stream_orders_df.join(source["customers"], on="customer_id")
    .join(items_df, on="order_id")
    .join(payments_df, on="order_id")
    .join(reviews_df, on="order_id", how="left")
    .select(
        expr("uuid()").alias("event_id"),
        date_format(purchase_time, "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("event_timestamp"),
        "order_id",
        "customer_id",
        "customer_city",
        "customer_state",
        "order_status",
        "items",
        "payments",
        "review",
    )
)

# COMMAND ----------

# Spark writes a folder, so the single part file is copied to the final name
(
    events_df.select(to_json(struct("*"), {"ignoreNullFields": "false"}).alias("value"))
    .coalesce(1)
    .write.mode("overwrite")
    .text(STREAM_TMP_DIR)
)

part_files = [
    file_info.path
    for file_info in dbutils.fs.ls(STREAM_TMP_DIR)
    if file_info.name.startswith("part-")
]
if len(part_files) != 1:
    raise RuntimeError(f"Expected one part file, found: {part_files}")

dbutils.fs.rm(STREAM_JSONL_PATH)
dbutils.fs.cp(part_files[0], STREAM_JSONL_PATH)
dbutils.fs.rm(STREAM_TMP_DIR, recurse=True)

# COMMAND ----------

print("Rows per historical table:")
for table_name in SOURCE_FILES:
    print(f"  {table_name}: {read_csv(f'{HISTORICAL_DIR}/{table_name}').count()}")

print(f"Events in sample_events.jsonl: {spark.read.text(STREAM_JSONL_PATH).count()}")
