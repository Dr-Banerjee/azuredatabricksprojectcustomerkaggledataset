# Databricks Lakeflow pipeline source
from pyspark import pipelines as dp
from pyspark.sql.functions import (
    aggregate,
    array,
    coalesce,
    col,
    concat_ws,
    count,
    datediff,
    desc,
    explode,
    expr,
    filter as array_filter,
    greatest,
    length,
    lit,
    lower,
    max as spark_max,
    regexp_replace,
    row_number,
    size,
    sum as spark_sum,
    to_timestamp,
    trim,
    upper,
    when,
)
from pyspark.sql.window import Window

CATALOG = "olist"
VALID_PAYMENT_TYPES = ["credit_card", "boleto", "voucher", "debit_card"]
STREAM_SOURCE_FILE = "eventhubs:olist-orders-events"
OBT_TABLE = f"{CATALOG}.silver_pl.obt_order_items"
HISTORICAL_FLOW = "obt_order_items_historical"
STREAM_FLOW = "obt_order_items_stream"

OBT_COLUMNS = [
    "order_id",
    "order_item_id",
    "product_id",
    "seller_id",
    "shipping_limit_date",
    "price",
    "freight_value",
    "customer_id",
    "order_status",
    "order_purchase_timestamp",
    "order_approved_at",
    "order_delivered_carrier_date",
    "order_delivered_customer_date",
    "order_estimated_delivery_date",
    "customer_unique_id",
    "customer_zip_code_prefix",
    "customer_city",
    "customer_state",
    "product_category_name",
    "product_category_name_en",
    "product_weight_g",
    "product_length_cm",
    "product_height_cm",
    "product_width_cm",
    "product_photos_qty",
    "seller_zip_code_prefix",
    "seller_city",
    "seller_state",
    "paid_credit_card",
    "paid_boleto",
    "paid_voucher",
    "paid_debit_card",
    "order_total_payment_value",
    "payment_count",
    "max_payment_installments",
    "review_id",
    "review_score",
    "review_comment_title",
    "review_comment_message",
    "review_creation_date",
    "review_answer_timestamp",
    "review_full_text",
    "has_text_comment",
    "total_item_value",
    "delivery_time_days",
    "estimated_vs_actual_days",
    "is_delayed",
    "item_count",
    "order_items_value",
    "order_freight_value",
    "_ingested_at",
    "_ingestion_source",
    "_source_rank",
    "_cdc_ts",
    "event_id",
]


def bronze_table(table_name: str) -> str:
    return f"{CATALOG}.bronze_pl.{table_name}"


def _dedup_latest(df, key_cols):
    window = Window.partitionBy(*key_cols).orderBy(desc("_ingested_at"))
    return (
        df.withColumn("_dedup_rank", row_number().over(window))
        .filter(col("_dedup_rank") == 1)
        .drop("_dedup_rank")
    )


def _clean_review_text(column_name):
    return trim(
        regexp_replace(
            regexp_replace(col(column_name), r"[\r\n]+", " "),
            r" +",
            " ",
        )
    )


def _historical_orders():
    return (
        _dedup_latest(spark.read.table(bronze_table("orders")), ["order_id"])
        .filter(col("order_id").isNotNull())
        .withColumn("order_status", lower(trim(col("order_status"))))
        .withColumn(
            "order_purchase_timestamp",
            to_timestamp(col("order_purchase_timestamp"), "yyyy-MM-dd HH:mm:ss"),
        )
        .withColumn(
            "order_approved_at",
            to_timestamp(col("order_approved_at"), "yyyy-MM-dd HH:mm:ss"),
        )
        .withColumn(
            "order_delivered_carrier_date",
            to_timestamp(col("order_delivered_carrier_date"), "yyyy-MM-dd HH:mm:ss"),
        )
        .withColumn(
            "order_delivered_customer_date",
            to_timestamp(col("order_delivered_customer_date"), "yyyy-MM-dd HH:mm:ss"),
        )
        .withColumn(
            "order_estimated_delivery_date",
            to_timestamp(col("order_estimated_delivery_date"), "yyyy-MM-dd HH:mm:ss"),
        )
        .select(
            "order_id",
            "customer_id",
            "order_status",
            "order_purchase_timestamp",
            "order_approved_at",
            "order_delivered_carrier_date",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
            "_ingested_at",
        )
    )


def _historical_order_items():
    return (
        spark.read.table(bronze_table("order_items"))
        .withColumn("order_item_id", col("order_item_id").cast("string"))
        .withColumn("price", col("price").cast("decimal(10,2)"))
        .withColumn("freight_value", col("freight_value").cast("decimal(10,2)"))
        .filter((col("price") >= 0) & (col("freight_value") >= 0))
        .transform(lambda df: _dedup_latest(df, ["order_id", "order_item_id"]))
        .select(
            "order_id",
            "order_item_id",
            "product_id",
            "seller_id",
            "shipping_limit_date",
            "price",
            "freight_value",
            "_ingested_at",
            "_ingestion_source",
        )
    )


def _historical_payments():
    return (
        _dedup_latest(
            spark.read.table(bronze_table("order_payments")),
            ["order_id", "payment_sequential"],
        )
        .withColumn("payment_sequential", col("payment_sequential").cast("int"))
        .withColumn("payment_type", lower(trim(col("payment_type"))))
        .withColumn("payment_installments", col("payment_installments").cast("int"))
        .withColumn("payment_value", col("payment_value").cast("decimal(10,2)"))
        .filter(col("order_id").isNotNull())
        .filter(col("payment_sequential").isNotNull())
        .filter(col("payment_type").isin(*VALID_PAYMENT_TYPES))
        .filter(col("payment_value") >= 0)
        .select(
            "order_id",
            "payment_sequential",
            "payment_type",
            "payment_installments",
            "payment_value",
        )
    )


def _historical_reviews():
    return (
        spark.read.table(bronze_table("order_reviews"))
        .filter(col("review_id").rlike("^[0-9a-f]{32}$"))
        .filter(col("order_id").rlike("^[0-9a-f]{32}$"))
        .filter(col("review_score").isin("1", "2", "3", "4", "5"))
        .transform(lambda df: _dedup_latest(df, ["review_id"]))
        .withColumn("review_score", expr("try_cast(review_score as int)"))
        .withColumn("review_comment_title", _clean_review_text("review_comment_title"))
        .withColumn("review_comment_message", _clean_review_text("review_comment_message"))
        .withColumn(
            "review_creation_date",
            expr("try_to_timestamp(review_creation_date, 'yyyy-MM-dd HH:mm:ss')"),
        )
        .withColumn(
            "review_answer_timestamp",
            expr("try_to_timestamp(review_answer_timestamp, 'yyyy-MM-dd HH:mm:ss')"),
        )
        .withColumn(
            "review_comment_title",
            when(length(col("review_comment_title")) == 0, lit(None).cast("string")).otherwise(
                col("review_comment_title")
            ),
        )
        .withColumn(
            "review_comment_message",
            when(
                length(col("review_comment_message")) == 0, lit(None).cast("string")
            ).otherwise(col("review_comment_message")),
        )
        .withColumn(
            "review_full_text",
            trim(concat_ws(" ", col("review_comment_title"), col("review_comment_message"))),
        )
        .withColumn(
            "has_text_comment",
            col("review_full_text").isNotNull() & (length(col("review_full_text")) > 0),
        )
        .filter(col("review_score").between(1, 5))
        .select(
            "review_id",
            "order_id",
            "review_score",
            "review_comment_title",
            "review_comment_message",
            "review_creation_date",
            "review_answer_timestamp",
            "review_full_text",
            "has_text_comment",
        )
    )


def _historical_customers():
    return (
        _dedup_latest(spark.read.table(bronze_table("customers")), ["customer_id"])
        .filter(col("customer_id").isNotNull())
        .withColumn("customer_city", lower(trim(col("customer_city"))))
        .withColumn("customer_state", upper(trim(col("customer_state"))))
        .select(
            "customer_id",
            "customer_unique_id",
            "customer_zip_code_prefix",
            "customer_city",
            "customer_state",
        )
    )


def _historical_products():
    products_df = (
        _dedup_latest(spark.read.table(bronze_table("products")), ["product_id"])
        .filter(col("product_id").isNotNull())
        .withColumn("product_category_name", lower(trim(col("product_category_name"))))
        .withColumn("product_photos_qty", col("product_photos_qty").cast("int"))
        .withColumn("product_weight_g", col("product_weight_g").cast("int"))
        .withColumn("product_length_cm", col("product_length_cm").cast("int"))
        .withColumn("product_height_cm", col("product_height_cm").cast("int"))
        .withColumn("product_width_cm", col("product_width_cm").cast("int"))
    )
    translation_df = (
        _dedup_latest(
            spark.read.table(bronze_table("category_translation")),
            ["product_category_name"],
        ).select(
            lower(trim(col("product_category_name"))).alias("product_category_name"),
            lower(trim(col("product_category_name_english"))).alias("product_category_name_en"),
        )
    )
    return (
        products_df.join(translation_df, on="product_category_name", how="left")
        .withColumn(
            "product_category_name_en",
            coalesce(col("product_category_name_en"), lit("unknown")),
        )
        .select(
            "product_category_name",
            "product_id",
            "product_photos_qty",
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm",
            "product_category_name_en",
        )
    )


def _historical_sellers():
    return (
        _dedup_latest(spark.read.table(bronze_table("sellers")), ["seller_id"])
        .filter(col("seller_id").isNotNull())
        .withColumn("seller_city", lower(trim(col("seller_city"))))
        .withColumn("seller_state", upper(trim(col("seller_state"))))
        .select(
            "seller_id",
            "seller_zip_code_prefix",
            "seller_city",
            "seller_state",
        )
    )


def _payments_pivot(payments_df):
    return (
        payments_df.groupBy("order_id")
        .agg(
            spark_sum(
                when(col("payment_type") == "credit_card", col("payment_value")).otherwise(lit(0))
            ).alias("paid_credit_card"),
            spark_sum(
                when(col("payment_type") == "boleto", col("payment_value")).otherwise(lit(0))
            ).alias("paid_boleto"),
            spark_sum(
                when(col("payment_type") == "voucher", col("payment_value")).otherwise(lit(0))
            ).alias("paid_voucher"),
            spark_sum(
                when(col("payment_type") == "debit_card", col("payment_value")).otherwise(lit(0))
            ).alias("paid_debit_card"),
            spark_sum("payment_value").alias("order_total_payment_value"),
            count("*").alias("payment_count"),
            spark_max("payment_installments").alias("max_payment_installments"),
        )
        .select(
            col("order_id"),
            col("paid_credit_card").cast("decimal(10,2)").alias("paid_credit_card"),
            col("paid_boleto").cast("decimal(10,2)").alias("paid_boleto"),
            col("paid_voucher").cast("decimal(10,2)").alias("paid_voucher"),
            col("paid_debit_card").cast("decimal(10,2)").alias("paid_debit_card"),
            col("order_total_payment_value").cast("decimal(10,2)").alias(
                "order_total_payment_value"
            ),
            col("payment_count").cast("int").alias("payment_count"),
            col("max_payment_installments").cast("int").alias("max_payment_installments"),
        )
    )


def _latest_reviews(reviews_df):
    return (
        reviews_df.withColumn(
            "rn",
            row_number().over(
                Window.partitionBy("order_id").orderBy(col("review_creation_date").desc_nulls_last())
            ),
        )
        .filter(col("rn") == 1)
        .drop("rn")
    )


def _order_item_totals(items_df):
    return items_df.groupBy("order_id").agg(
        count("*").cast("long").alias("item_count"),
        spark_sum("price").cast("decimal(10,2)").alias("order_items_value"),
        spark_sum("freight_value").cast("decimal(10,2)").alias("order_freight_value"),
    )


def _with_delivery_metrics(df):
    return (
        df.withColumn(
            "total_item_value",
            (col("price") + col("freight_value")).cast("decimal(10,2)"),
        )
        .withColumn(
            "delivery_time_days",
            datediff(col("order_delivered_customer_date"), col("order_purchase_timestamp")),
        )
        .withColumn(
            "estimated_vs_actual_days",
            datediff(col("order_estimated_delivery_date"), col("order_delivered_customer_date")),
        )
        .withColumn(
            "is_delayed",
            col("order_delivered_customer_date").isNotNull()
            & col("order_estimated_delivery_date").isNotNull()
            & (col("order_delivered_customer_date") > col("order_estimated_delivery_date")),
        )
    )


def _zero_payment_defaults(df):
    return (
        df.withColumn(
            "paid_credit_card",
            coalesce(col("paid_credit_card"), lit(0).cast("decimal(10,2)")),
        )
        .withColumn("paid_boleto", coalesce(col("paid_boleto"), lit(0).cast("decimal(10,2)")))
        .withColumn("paid_voucher", coalesce(col("paid_voucher"), lit(0).cast("decimal(10,2)")))
        .withColumn(
            "paid_debit_card",
            coalesce(col("paid_debit_card"), lit(0).cast("decimal(10,2)")),
        )
        .withColumn(
            "order_total_payment_value",
            coalesce(col("order_total_payment_value"), lit(0).cast("decimal(10,2)")),
        )
        .withColumn("payment_count", coalesce(col("payment_count"), lit(0)))
        .withColumn(
            "max_payment_installments",
            coalesce(col("max_payment_installments"), lit(0)),
        )
    )


def _historical_obt_snapshot():
    items_df = _historical_order_items()
    orders_df = _historical_orders()
    customers_df = _historical_customers()
    products_df = _historical_products()
    sellers_df = _historical_sellers()
    payments_df = _payments_pivot(_historical_payments())
    reviews_df = _latest_reviews(_historical_reviews())
    totals_df = _order_item_totals(items_df)

    joined_df = (
        items_df.alias("i")
        .join(orders_df.alias("o"), col("i.order_id") == col("o.order_id"), "left")
        .join(customers_df.alias("c"), col("o.customer_id") == col("c.customer_id"), "left")
        .join(products_df.alias("p"), col("i.product_id") == col("p.product_id"), "left")
        .join(sellers_df.alias("s"), col("i.seller_id") == col("s.seller_id"), "left")
        .join(payments_df.alias("pay"), col("i.order_id") == col("pay.order_id"), "left")
        .join(reviews_df.alias("r"), col("i.order_id") == col("r.order_id"), "left")
        .join(totals_df.alias("t"), col("i.order_id") == col("t.order_id"), "left")
        .select(
            col("i.order_id").alias("order_id"),
            col("i.order_item_id").alias("order_item_id"),
            col("i.product_id").alias("product_id"),
            col("i.seller_id").alias("seller_id"),
            col("i.shipping_limit_date").alias("shipping_limit_date"),
            col("i.price").alias("price"),
            col("i.freight_value").alias("freight_value"),
            col("o.customer_id").alias("customer_id"),
            col("o.order_status").alias("order_status"),
            col("o.order_purchase_timestamp").alias("order_purchase_timestamp"),
            col("o.order_approved_at").alias("order_approved_at"),
            col("o.order_delivered_carrier_date").alias("order_delivered_carrier_date"),
            col("o.order_delivered_customer_date").alias("order_delivered_customer_date"),
            col("o.order_estimated_delivery_date").alias("order_estimated_delivery_date"),
            col("c.customer_unique_id").alias("customer_unique_id"),
            col("c.customer_zip_code_prefix").alias("customer_zip_code_prefix"),
            col("c.customer_city").alias("customer_city"),
            col("c.customer_state").alias("customer_state"),
            col("p.product_category_name").alias("product_category_name"),
            col("p.product_category_name_en").alias("product_category_name_en"),
            col("p.product_weight_g").alias("product_weight_g"),
            col("p.product_length_cm").alias("product_length_cm"),
            col("p.product_height_cm").alias("product_height_cm"),
            col("p.product_width_cm").alias("product_width_cm"),
            col("p.product_photos_qty").alias("product_photos_qty"),
            col("s.seller_zip_code_prefix").alias("seller_zip_code_prefix"),
            col("s.seller_city").alias("seller_city"),
            col("s.seller_state").alias("seller_state"),
            col("pay.paid_credit_card").alias("paid_credit_card"),
            col("pay.paid_boleto").alias("paid_boleto"),
            col("pay.paid_voucher").alias("paid_voucher"),
            col("pay.paid_debit_card").alias("paid_debit_card"),
            col("pay.order_total_payment_value").alias("order_total_payment_value"),
            col("pay.payment_count").alias("payment_count"),
            col("pay.max_payment_installments").alias("max_payment_installments"),
            col("r.review_id").alias("review_id"),
            col("r.review_score").alias("review_score"),
            col("r.review_comment_title").alias("review_comment_title"),
            col("r.review_comment_message").alias("review_comment_message"),
            col("r.review_creation_date").alias("review_creation_date"),
            col("r.review_answer_timestamp").alias("review_answer_timestamp"),
            col("r.review_full_text").alias("review_full_text"),
            col("r.has_text_comment").alias("has_text_comment"),
            col("t.item_count").alias("item_count"),
            col("t.order_items_value").alias("order_items_value"),
            col("t.order_freight_value").alias("order_freight_value"),
            col("i._ingested_at").alias("_ingested_at"),
            col("i._ingestion_source").alias("_ingestion_source"),
        )
    )
    return (
        _with_delivery_metrics(_zero_payment_defaults(joined_df))
        .withColumn("_source_rank", lit(0))
        .withColumn("_cdc_ts", col("_ingested_at"))
        .withColumn("event_id", lit(""))
        .select(*OBT_COLUMNS)
        .filter(col("order_id").isNotNull() & col("order_item_id").isNotNull())
    )


def _valid_stream_payments():
    return array_filter(
        coalesce(col("payments"), array()),
        lambda payment: lower(trim(payment["payment_type"])).isin(*VALID_PAYMENT_TYPES)
        & (payment["payment_value"] >= lit(0)),
    )


def _valid_stream_items():
    return array_filter(
        coalesce(col("items"), array()),
        lambda item: item["order_item_id"].isNotNull()
        & (item["price"] >= lit(0))
        & (item["freight_value"] >= lit(0)),
    )


def _stream_payment_amount(payments_col, payment_type):
    return aggregate(
        array_filter(
            payments_col,
            lambda payment: lower(trim(payment["payment_type"])) == lit(payment_type),
        ),
        lit(0).cast("decimal(10,2)"),
        lambda acc, payment: (acc + payment["payment_value"].cast("decimal(10,2)")).cast(
            "decimal(10,2)"
        ),
    )


def _stream_obt_snapshot():
    events_df = (
        spark.readStream.table(bronze_table("stream_order_events"))
        .filter(col("order_id").isNotNull())
        .withColumn("valid_items", _valid_stream_items())
        .withColumn("valid_payments", _valid_stream_payments())
        .filter(size(col("valid_items")) > 0)
        .withColumn("item_count", size(col("valid_items")).cast("long"))
        .withColumn(
            "order_items_value",
            aggregate(
                col("valid_items"),
                lit(0).cast("decimal(10,2)"),
                lambda acc, item: (acc + item["price"].cast("decimal(10,2)")).cast("decimal(10,2)"),
            ),
        )
        .withColumn(
            "order_freight_value",
            aggregate(
                col("valid_items"),
                lit(0).cast("decimal(10,2)"),
                lambda acc, item: (acc + item["freight_value"].cast("decimal(10,2)")).cast(
                    "decimal(10,2)"
                ),
            ),
        )
        .withColumn(
            "paid_credit_card",
            when(
                size(col("valid_payments")) > 0,
                _stream_payment_amount(col("valid_payments"), "credit_card"),
            ),
        )
        .withColumn(
            "paid_boleto",
            when(
                size(col("valid_payments")) > 0,
                _stream_payment_amount(col("valid_payments"), "boleto"),
            ),
        )
        .withColumn(
            "paid_voucher",
            when(
                size(col("valid_payments")) > 0,
                _stream_payment_amount(col("valid_payments"), "voucher"),
            ),
        )
        .withColumn(
            "paid_debit_card",
            when(
                size(col("valid_payments")) > 0,
                _stream_payment_amount(col("valid_payments"), "debit_card"),
            ),
        )
        .withColumn(
            "order_total_payment_value",
            when(
                size(col("valid_payments")) > 0,
                aggregate(
                    col("valid_payments"),
                    lit(0).cast("decimal(10,2)"),
                    lambda acc, payment: (
                        acc + payment["payment_value"].cast("decimal(10,2)")
                    ).cast("decimal(10,2)"),
                ),
            ),
        )
        .withColumn(
            "payment_count",
            when(size(col("valid_payments")) > 0, size(col("valid_payments"))),
        )
        .withColumn(
            "max_payment_installments",
            when(
                size(col("valid_payments")) > 0,
                aggregate(
                    col("valid_payments"),
                    lit(0),
                    lambda acc, payment: greatest(
                        acc, coalesce(payment["payment_installments"], lit(0))
                    ),
                ),
            ),
        )
        .withColumn(
            "has_valid_review",
            col("review").isNotNull() & col("review.review_score").between(1, 5),
        )
        .withColumn(
            "review_id",
            when(col("has_valid_review"), col("review.review_id")),
        )
        .withColumn(
            "review_score",
            when(col("has_valid_review"), col("review.review_score").cast("int")),
        )
        .withColumn(
            "review_comment_title",
            when(
                col("has_valid_review"),
                trim(regexp_replace(col("review.review_comment_title"), r"\s+", " ")),
            ),
        )
        .withColumn(
            "review_comment_message",
            when(
                col("has_valid_review"),
                trim(regexp_replace(col("review.review_comment_message"), r"\s+", " ")),
            ),
        )
        .withColumn(
            "review_full_text",
            when(
                col("has_valid_review"),
                trim(
                    regexp_replace(
                        concat_ws(
                            " ", col("review_comment_title"), col("review_comment_message")
                        ),
                        r"\s+",
                        " ",
                    )
                ),
            ),
        )
        .withColumn(
            "has_text_comment",
            when(
                col("has_valid_review"),
                col("review_full_text").isNotNull() & (col("review_full_text") != ""),
            ),
        )
        .select(
            "event_id",
            "event_timestamp",
            "order_id",
            "customer_id",
            "customer_city",
            "customer_state",
            "order_status",
            "valid_items",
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
            "review_id",
            "review_score",
            "review_comment_title",
            "review_comment_message",
            "review_full_text",
            "has_text_comment",
            "_ingested_at",
        )
    )

    items_df = events_df.select(
        "event_id",
        "event_timestamp",
        "order_id",
        "customer_id",
        "customer_city",
        "customer_state",
        "order_status",
        explode("valid_items").alias("item"),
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
        "review_id",
        "review_score",
        "review_comment_title",
        "review_comment_message",
        "review_full_text",
        "has_text_comment",
        "_ingested_at",
    )

    hist_orders_df = _historical_orders()
    hist_customers_df = _historical_customers()
    hist_products_df = _historical_products()
    hist_sellers_df = _historical_sellers()

    joined_df = (
        items_df.alias("e")
        .join(hist_orders_df.alias("o"), col("e.order_id") == col("o.order_id"), "left")
        .join(
            hist_customers_df.alias("c"),
            coalesce(col("e.customer_id"), col("o.customer_id")) == col("c.customer_id"),
            "left",
        )
        .join(
            hist_products_df.alias("p"),
            col("e.item.product_id") == col("p.product_id"),
            "left",
        )
        .join(
            hist_sellers_df.alias("s"),
            col("e.item.seller_id") == col("s.seller_id"),
            "left",
        )
        .select(
            col("e.order_id").alias("order_id"),
            col("e.item.order_item_id").cast("string").alias("order_item_id"),
            col("e.item.product_id").alias("product_id"),
            col("e.item.seller_id").alias("seller_id"),
            lit(None).cast("string").alias("shipping_limit_date"),
            col("e.item.price").cast("decimal(10,2)").alias("price"),
            col("e.item.freight_value").cast("decimal(10,2)").alias("freight_value"),
            coalesce(col("e.customer_id"), col("o.customer_id")).alias("customer_id"),
            coalesce(lower(trim(col("e.order_status"))), col("o.order_status")).alias(
                "order_status"
            ),
            coalesce(
                to_timestamp(col("e.event_timestamp")), col("o.order_purchase_timestamp")
            ).alias("order_purchase_timestamp"),
            col("o.order_approved_at").alias("order_approved_at"),
            col("o.order_delivered_carrier_date").alias("order_delivered_carrier_date"),
            col("o.order_delivered_customer_date").alias("order_delivered_customer_date"),
            col("o.order_estimated_delivery_date").alias("order_estimated_delivery_date"),
            col("c.customer_unique_id").alias("customer_unique_id"),
            col("c.customer_zip_code_prefix").alias("customer_zip_code_prefix"),
            coalesce(lower(trim(col("e.customer_city"))), col("c.customer_city")).alias(
                "customer_city"
            ),
            coalesce(upper(trim(col("e.customer_state"))), col("c.customer_state")).alias(
                "customer_state"
            ),
            col("p.product_category_name").alias("product_category_name"),
            coalesce(
                lower(trim(col("e.item.product_category_en"))),
                col("p.product_category_name_en"),
            ).alias("product_category_name_en"),
            col("p.product_weight_g").alias("product_weight_g"),
            col("p.product_length_cm").alias("product_length_cm"),
            col("p.product_height_cm").alias("product_height_cm"),
            col("p.product_width_cm").alias("product_width_cm"),
            col("p.product_photos_qty").alias("product_photos_qty"),
            col("s.seller_zip_code_prefix").alias("seller_zip_code_prefix"),
            col("s.seller_city").alias("seller_city"),
            col("s.seller_state").alias("seller_state"),
            col("e.paid_credit_card").cast("decimal(10,2)").alias("paid_credit_card"),
            col("e.paid_boleto").cast("decimal(10,2)").alias("paid_boleto"),
            col("e.paid_voucher").cast("decimal(10,2)").alias("paid_voucher"),
            col("e.paid_debit_card").cast("decimal(10,2)").alias("paid_debit_card"),
            col("e.order_total_payment_value")
            .cast("decimal(10,2)")
            .alias("order_total_payment_value"),
            col("e.payment_count").cast("int").alias("payment_count"),
            col("e.max_payment_installments").cast("int").alias("max_payment_installments"),
            col("e.review_id").alias("review_id"),
            col("e.review_score").alias("review_score"),
            col("e.review_comment_title").alias("review_comment_title"),
            col("e.review_comment_message").alias("review_comment_message"),
            when(
                col("e.review_id").isNotNull(),
                to_timestamp(col("e.event_timestamp")),
            ).alias("review_creation_date"),
            lit(None).cast("timestamp").alias("review_answer_timestamp"),
            col("e.review_full_text").alias("review_full_text"),
            col("e.has_text_comment").alias("has_text_comment"),
            col("e.item_count").alias("item_count"),
            col("e.order_items_value").alias("order_items_value"),
            col("e.order_freight_value").alias("order_freight_value"),
            col("e._ingested_at").alias("_ingested_at"),
            lit("eventhubs_stream").alias("_ingestion_source"),
            lit(1).alias("_source_rank"),
            coalesce(to_timestamp(col("e.event_timestamp")), col("e._ingested_at")).alias(
                "_cdc_ts"
            ),
            coalesce(col("e.event_id"), lit("")).alias("event_id"),
        )
    )
    return _with_delivery_metrics(joined_df).select(*OBT_COLUMNS)


dp.create_streaming_table(
    name=OBT_TABLE,
    comment="Append-only order-item OBT snapshots from historical Bronze and Event Hubs",
)


@dp.append_flow(
    target=OBT_TABLE,
    name=HISTORICAL_FLOW,
    once=True,
    comment="One-time historical OBT snapshot backfill",
)
def obt_order_items_historical():
    return _historical_obt_snapshot()


@dp.append_flow(
    target=OBT_TABLE,
    name=STREAM_FLOW,
    depends_on=HISTORICAL_FLOW,
    comment="Append complete OBT snapshots from new Event Hubs order events",
)
def obt_order_items_stream():
    return _stream_obt_snapshot()
