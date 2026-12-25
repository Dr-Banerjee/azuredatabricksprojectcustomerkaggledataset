# Databricks notebook source
# Validate the Lakeflow pipeline tables after a successful update.
# Silver OBT is an append-only snapshot log. Gold CDC tables hold current state.

from pyspark.sql.functions import col

print("=== COUNTS ===")
for table_name in [
    "olist.bronze_pl.orders",
    "olist.bronze_pl.stream_order_events",
    "olist.silver_pl.obt_order_items",
    "olist.gold_pl.dim_date",
    "olist.gold_pl.dim_customer",
    "olist.gold_pl.dim_product",
    "olist.gold_pl.dim_seller",
    "olist.gold_pl.fact_order_items",
    "olist.gold_pl.fact_orders",
    "olist.gold_pl.reviews_for_search",
]:
    print(f"{table_name}: {spark.table(table_name).count()}")

print("\n=== FAN-OUT ===")
fact_items = spark.table("olist.gold_pl.fact_order_items").count()
obt_current = (
    spark.table("olist.silver_pl.obt_order_items")
    .select("order_id", "order_item_id")
    .dropDuplicates(["order_id", "order_item_id"])
    .count()
)
print(
    f"gold_fact_order_items={fact_items} current_obt_keys={obt_current} match={fact_items == obt_current}"
)

print("\n=== KEY UNIQUENESS ===")
for table_name, key_cols in [
    ("olist.gold_pl.dim_customer", ["customer_id"]),
    ("olist.gold_pl.dim_product", ["product_id"]),
    ("olist.gold_pl.dim_seller", ["seller_id"]),
    ("olist.gold_pl.fact_order_items", ["order_id", "order_item_id"]),
    ("olist.gold_pl.fact_orders", ["order_id"]),
    ("olist.gold_pl.reviews_for_search", ["review_id"]),
]:
    duplicate_keys = (
        spark.table(table_name).groupBy(*key_cols).count().filter(col("count") > 1).count()
    )
    print(f"{table_name}: duplicate_keys={duplicate_keys}")

print("\n=== LIVE ORDER ===")
order_id = "set latest order id here"
print(
    "fact_order_items:",
    spark.table("olist.gold_pl.fact_order_items").filter(col("order_id") == order_id).count(),
)
print(
    "fact_orders:",
    spark.table("olist.gold_pl.fact_orders").filter(col("order_id") == order_id).count(),
)
print(
    "reviews_for_search:",
    spark.table("olist.gold_pl.reviews_for_search").filter(col("order_id") == order_id).count(),
)
