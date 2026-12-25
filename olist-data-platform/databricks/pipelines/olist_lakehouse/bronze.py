# Databricks Lakeflow pipeline source
from pyspark import pipelines as dp
from pyspark.sql.functions import col, current_timestamp, from_json, lit
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

CATALOG = "olist"
BRONZE_SCHEMA = "bronze_pl"
HISTORICAL_DIR = "/Volumes/olist/raw/landing/historical"
BRONZE_TABLES = [
    "orders",
    "order_items",
    "order_payments",
    "order_reviews",
    "customers",
    "products",
    "sellers",
    "geolocation",
    "category_translation",
]


def bronze_table(table_name: str) -> str:
    return f"{CATALOG}.{BRONZE_SCHEMA}.{table_name}"


def conf_or_default(key: str, default: str) -> str:
    try:
        value = spark.conf.get(key, default)
    except Exception:
        value = default
    return value if value else default


def required_conf(key: str) -> str:
    value = conf_or_default(key, "")
    if not value:
        raise ValueError(f"Set '{key}' in the pipeline configuration.")
    return value


ITEM_SCHEMA = StructType(
    [
        StructField("order_item_id", IntegerType()),
        StructField("product_id", StringType()),
        StructField("product_category_en", StringType()),
        StructField("seller_id", StringType()),
        StructField("price", DoubleType()),
        StructField("freight_value", DoubleType()),
    ]
)

PAYMENT_SCHEMA = StructType(
    [
        StructField("payment_sequential", IntegerType()),
        StructField("payment_type", StringType()),
        StructField("payment_installments", IntegerType()),
        StructField("payment_value", DoubleType()),
    ]
)

REVIEW_SCHEMA = StructType(
    [
        StructField("review_id", StringType()),
        StructField("review_score", IntegerType()),
        StructField("review_comment_title", StringType()),
        StructField("review_comment_message", StringType()),
    ]
)

EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("event_timestamp", StringType()),
        StructField("order_id", StringType()),
        StructField("customer_id", StringType()),
        StructField("customer_city", StringType()),
        StructField("customer_state", StringType()),
        StructField("order_status", StringType()),
        StructField("items", ArrayType(ITEM_SCHEMA)),
        StructField("payments", ArrayType(PAYMENT_SCHEMA)),
        StructField("review", REVIEW_SCHEMA),
    ]
)


def _historical_bronze(table_name: str):
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("pathGlobFilter", "*.csv")
        .option("multiLine", "true")
        .option("escape", '"')
        .load(f"{HISTORICAL_DIR}/{table_name}")
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_source_file", col("_metadata.file_path"))
        .withColumn("_ingestion_source", lit("batch_historical"))
    )


def _register_historical_table(table_name: str) -> None:
    @dp.table(
        name=bronze_table(table_name),
        comment=f"Historical {table_name} CSV ingested with Auto Loader",
    )
    def historical_table():
        return _historical_bronze(table_name)


for bronze_name in BRONZE_TABLES:
    _register_historical_table(bronze_name)


def _eventhubs_kafka_options() -> dict:
    eh_namespace = required_conf("olist.eh.namespace")
    eh_topic = conf_or_default("olist.eh.topic", "olist-orders-events")
    secret_scope = conf_or_default("olist.eh.secret_scope", "olist-kv-scope")
    secret_key = conf_or_default("olist.eh.secret_key", "databricks-listener")
    eh_conn_str = dbutils.secrets.get(scope=secret_scope, key=secret_key)

    return {
        "kafka.bootstrap.servers": f"{eh_namespace}.servicebus.windows.net:9093",
        "subscribe": eh_topic,
        "kafka.security.protocol": "SASL_SSL",
        "kafka.sasl.mechanism": "PLAIN",
        "kafka.sasl.jaas.config": (
            "kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule "
            f'required username="$ConnectionString" password="{eh_conn_str}";'
        ),
        "startingOffsets": "earliest",
        "failOnDataLoss": "false",
    }


@dp.table(
    name=bronze_table("stream_order_events"),
    comment="Raw Event Hubs order events parsed from the Kafka endpoint",
)
def stream_order_events():
    raw_stream_df = spark.readStream.format("kafka").options(**_eventhubs_kafka_options()).load()
    return (
        raw_stream_df.selectExpr(
            "CAST(value AS STRING) AS raw_json",
            "topic",
            "partition",
            "offset",
            "timestamp AS kafka_timestamp",
        )
        .withColumn("event", from_json(col("raw_json"), EVENT_SCHEMA))
        .select(
            "raw_json",
            "topic",
            "partition",
            "offset",
            "kafka_timestamp",
            "event.*",
            current_timestamp().alias("_ingested_at"),
            lit("eventhubs_stream").alias("_ingestion_source"),
        )
    )
