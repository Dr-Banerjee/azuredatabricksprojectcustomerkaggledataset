# Databricks Lakeflow pipeline source
from pyspark import pipelines as dp
from pyspark.sql.functions import (
    col,
    date_format,
    dayofweek,
    explode,
    lit,
    month,
    quarter,
    sequence,
    sha2,
    struct,
    to_date,
    weekofyear,
    when,
    year,
)

CATALOG = "olist"
SILVER_OBT = f"{CATALOG}.silver_pl.obt_order_items"
CDC_SEQUENCE = struct("_source_rank", "_cdc_ts", "event_id")
CDC_SEQUENCE_COLUMNS = ["_source_rank", "_cdc_ts", "event_id"]


def gold_table(table_name: str) -> str:
    return f"{CATALOG}.gold_pl.{table_name}"


def _obt_stream():
    return spark.readStream.table(SILVER_OBT)


def _create_cdc_table(table_name: str, comment: str) -> None:
    dp.create_streaming_table(name=gold_table(table_name), comment=comment)


@dp.materialized_view(
    name=gold_table("dim_date"),
    comment="Generated date dimension from 2016-01-01 to 2030-12-31",
)
def dim_date():
    return (
        spark.range(1)
        .select(
            explode(
                sequence(
                    to_date(lit("2016-01-01")),
                    to_date(lit("2030-12-31")),
                    lit(1).cast("interval day"),
                )
            ).alias("date")
        )
        .withColumn("date_key", date_format(col("date"), "yyyyMMdd").cast("int"))
        .withColumn("year", year(col("date")))
        .withColumn("quarter", quarter(col("date")))
        .withColumn("month", month(col("date")))
        .withColumn("month_name", date_format(col("date"), "MMMM"))
        .withColumn("week_of_year", weekofyear(col("date")))
        .withColumn("day_of_week", dayofweek(col("date")))
        .withColumn(
            "is_weekend",
            when(col("day_of_week").isin(1, 7), lit(True)).otherwise(lit(False)),
        )
        .select(
            "date_key",
            "date",
            "year",
            "quarter",
            "month",
            "month_name",
            "week_of_year",
            "day_of_week",
            "is_weekend",
        )
    )


@dp.temporary_view
def dim_customer_cdc():
    return (
        _obt_stream()
        .filter(col("customer_id").isNotNull())
        .select(
            sha2(col("customer_id"), 256).alias("customer_key"),
            "customer_id",
            "customer_unique_id",
            "customer_city",
            "customer_state",
            "customer_zip_code_prefix",
            *CDC_SEQUENCE_COLUMNS,
        )
    )


@dp.temporary_view
def dim_product_cdc():
    return (
        _obt_stream()
        .filter(col("product_id").isNotNull())
        .select(
            sha2(col("product_id"), 256).alias("product_key"),
            "product_id",
            col("product_category_name_en").alias("product_category_en"),
            "product_weight_g",
            "product_photos_qty",
            *CDC_SEQUENCE_COLUMNS,
        )
    )


@dp.temporary_view
def dim_seller_cdc():
    return (
        _obt_stream()
        .filter(col("seller_id").isNotNull())
        .select(
            sha2(col("seller_id"), 256).alias("seller_key"),
            "seller_id",
            "seller_city",
            "seller_state",
            *CDC_SEQUENCE_COLUMNS,
        )
    )


@dp.temporary_view
def fact_order_items_cdc():
    return (
        _obt_stream()
        .filter(col("order_id").isNotNull() & col("order_item_id").isNotNull())
        .select(
            "order_id",
            "order_item_id",
            sha2(col("customer_id"), 256).alias("customer_key"),
            sha2(col("product_id"), 256).alias("product_key"),
            sha2(col("seller_id"), 256).alias("seller_key"),
            date_format(col("order_purchase_timestamp"), "yyyyMMdd").cast("int").alias(
                "purchase_date_key"
            ),
            col("price").alias("item_price"),
            "freight_value",
            "total_item_value",
            "delivery_time_days",
            "estimated_vs_actual_days",
            "is_delayed",
            "order_status",
            *CDC_SEQUENCE_COLUMNS,
        )
    )


@dp.temporary_view
def fact_orders_cdc():
    return (
        _obt_stream()
        .filter(col("order_id").isNotNull())
        .select(
            "order_id",
            sha2(col("customer_id"), 256).alias("customer_key"),
            date_format(col("order_purchase_timestamp"), "yyyyMMdd").cast("int").alias(
                "purchase_date_key"
            ),
            "order_status",
            "item_count",
            "order_items_value",
            "order_freight_value",
            "paid_credit_card",
            "paid_boleto",
            "paid_voucher",
            "paid_debit_card",
            "order_total_payment_value",
            "payment_count",
            "max_payment_installments",
            "review_score",
            *CDC_SEQUENCE_COLUMNS,
        )
    )


@dp.temporary_view
def reviews_for_search_cdc():
    return (
        _obt_stream()
        .filter(col("has_text_comment") == True)
        .filter(col("review_id").isNotNull())
        .filter(col("review_full_text").isNotNull())
        .select(
            "review_id",
            "order_id",
            "product_id",
            col("product_category_name_en").alias("product_category_en"),
            "review_score",
            "review_full_text",
            "review_creation_date",
            lit(False).alias("is_indexed"),
            *CDC_SEQUENCE_COLUMNS,
        )
    )


_create_cdc_table("dim_customer", "Current customer dimension from Silver OBT CDC")
_create_cdc_table("dim_product", "Current product dimension from Silver OBT CDC")
_create_cdc_table("dim_seller", "Current seller dimension from Silver OBT CDC")
_create_cdc_table(
    "fact_order_items",
    "Current order-item facts from Silver OBT CDC and deterministic dimension keys",
)
_create_cdc_table(
    "fact_orders",
    "Current order-grain facts so payment amounts are not double-counted",
)
_create_cdc_table("reviews_for_search", "Current text reviews for later AI Search indexing")

dp.create_auto_cdc_flow(
    name="dim_customer_cdc",
    target=gold_table("dim_customer"),
    source="dim_customer_cdc",
    keys=["customer_id"],
    sequence_by=CDC_SEQUENCE,
    ignore_null_updates=True,
    except_column_list=CDC_SEQUENCE_COLUMNS,
    stored_as_scd_type=1,
)
dp.create_auto_cdc_flow(
    name="dim_product_cdc",
    target=gold_table("dim_product"),
    source="dim_product_cdc",
    keys=["product_id"],
    sequence_by=CDC_SEQUENCE,
    ignore_null_updates=True,
    except_column_list=CDC_SEQUENCE_COLUMNS,
    stored_as_scd_type=1,
)
dp.create_auto_cdc_flow(
    name="dim_seller_cdc",
    target=gold_table("dim_seller"),
    source="dim_seller_cdc",
    keys=["seller_id"],
    sequence_by=CDC_SEQUENCE,
    ignore_null_updates=True,
    except_column_list=CDC_SEQUENCE_COLUMNS,
    stored_as_scd_type=1,
)
dp.create_auto_cdc_flow(
    name="fact_order_items_cdc",
    target=gold_table("fact_order_items"),
    source="fact_order_items_cdc",
    keys=["order_id", "order_item_id"],
    sequence_by=CDC_SEQUENCE,
    ignore_null_updates=True,
    except_column_list=CDC_SEQUENCE_COLUMNS,
    stored_as_scd_type=1,
)
dp.create_auto_cdc_flow(
    name="fact_orders_cdc",
    target=gold_table("fact_orders"),
    source="fact_orders_cdc",
    keys=["order_id"],
    sequence_by=CDC_SEQUENCE,
    ignore_null_updates=True,
    except_column_list=CDC_SEQUENCE_COLUMNS,
    stored_as_scd_type=1,
)
dp.create_auto_cdc_flow(
    name="reviews_for_search_cdc",
    target=gold_table("reviews_for_search"),
    source="reviews_for_search_cdc",
    keys=["review_id"],
    sequence_by=CDC_SEQUENCE,
    ignore_null_updates=True,
    except_column_list=CDC_SEQUENCE_COLUMNS,
    stored_as_scd_type=1,
)
