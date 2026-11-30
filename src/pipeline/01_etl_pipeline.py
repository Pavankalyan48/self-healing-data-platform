# Databricks notebook source
"""01 · Olist e-commerce ETL  (raw CSV in ADLS  ->  Unity Catalog Delta tables)

Reads 4 Olist CSVs from  abfss://<container>@<account>.dfs.core.windows.net/<raw-prefix>/
cleans them, runs a quality gate, and writes two managed Delta tables:
  <catalog>.<schema>.orders_table    one row per order item (items + order header)
  <catalog>.<schema>.products_table  one row per product (with English category)

Runs three ways with the same defaults:
  * pasted into a Databricks notebook  -> just Run all (no arguments needed)
  * as a job / bundle Python-script task -> pass --raw-prefix etc. to inject scenarios
  * locally in pytest                   -> --input-base <dir> --dry-run

Failures raise errors with clear, specific messages on purpose. They are what the
self-healing agent reads to diagnose a run.
"""
from __future__ import annotations

import argparse
import json

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

FILES = {
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "products": "olist_products_dataset.csv",
    "translation": "product_category_name_translation.csv",
}

REQUIRED_COLUMNS = {
    "orders": ["order_id", "customer_id", "order_status", "order_purchase_timestamp",
               "order_approved_at", "order_delivered_customer_date",
               "order_estimated_delivery_date"],
    "order_items": ["order_id", "order_item_id", "product_id", "seller_id",
                    "shipping_limit_date", "price", "freight_value"],
    "products": ["product_id", "product_category_name", "product_photos_qty",
                 "product_weight_g", "product_length_cm", "product_height_cm",
                 "product_width_cm"],
    "translation": ["product_category_name", "product_category_name_english"],
}


class SchemaDriftError(Exception):
    """Source file is missing columns the pipeline depends on."""


class QualityGateError(Exception):
    """Too many rows were rejected during cleaning."""


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Olist ETL -> Unity Catalog Delta")
    p.add_argument("--storage-account", default="selfhealdp1")
    p.add_argument("--container", default="ecommerce-lake")
    p.add_argument("--raw-prefix", default="raw-data")
    p.add_argument("--catalog", default="selfheal")
    p.add_argument("--schema", default="ecommerce")
    p.add_argument("--max-drop-pct", type=float, default=20.0)
    p.add_argument("--input-base", help="override input dir (local testing)")
    p.add_argument("--dry-run", action="store_true", help="transform + gate, skip writes")
    # parse_known_args: notebooks pass extra argv we must ignore
    args, _ = p.parse_known_args(argv)
    return args


def input_base(args) -> str:
    if args.input_base:
        return args.input_base.rstrip("/")
    return (f"abfss://{args.container}@{args.storage_account}.dfs.core.windows.net/"
            f"{args.raw_prefix.strip('/')}")


# ---------------------------------------------------------------- extract
def read_source(spark: SparkSession, base: str, key: str) -> DataFrame:
    path = f"{base}/{FILES[key]}"
    df = (spark.read.option("header", True).option("inferSchema", False)
          .option("quote", '"').option("escape", '"').option("multiLine", True)
          .csv(path))
    missing = [c for c in REQUIRED_COLUMNS[key] if c not in df.columns]
    if missing:
        raise SchemaDriftError(
            f"[{key}] {path} is missing required columns {missing}. "
            f"Columns found ({len(df.columns)}): {df.columns}")
    return df


# ---------------------------------------------------------------- transform
def trim_all(df: DataFrame) -> DataFrame:
    return df.select([F.trim(F.col(c)).alias(c) for c in df.columns])


def tcast(col: str, typ: str):
    return F.expr(f"try_cast(nullif(`{col}`, '') AS {typ})")


def clean_orders(df):
    df = trim_all(df).select(
        F.col("order_id"), F.col("customer_id"), F.lower("order_status").alias("order_status"),
        tcast("order_purchase_timestamp", "TIMESTAMP").alias("order_purchase_ts"),
        tcast("order_approved_at", "TIMESTAMP").alias("order_approved_ts"),
        tcast("order_delivered_customer_date", "TIMESTAMP").alias("order_delivered_ts"),
        tcast("order_estimated_delivery_date", "TIMESTAMP").alias("order_estimated_delivery_ts"))
    df = df.filter(F.col("order_id").isNotNull() & (F.col("order_id") != "")
                   & F.col("order_purchase_ts").isNotNull())
    return df.dropDuplicates(["order_id"])


def clean_order_items(df):
    df = trim_all(df).select(
        F.col("order_id"), tcast("order_item_id", "INT").alias("order_item_id"),
        F.col("product_id"), F.col("seller_id"),
        tcast("shipping_limit_date", "TIMESTAMP").alias("shipping_limit_ts"),
        tcast("price", "DECIMAL(10,2)").alias("price"),
        tcast("freight_value", "DECIMAL(10,2)").alias("freight_value"))
    df = df.filter(F.col("order_id").isNotNull() & (F.col("order_id") != "")
                   & F.col("order_item_id").isNotNull()
                   & F.col("product_id").isNotNull()
                   & F.col("price").isNotNull() & (F.col("price") >= 0))
    return df.dropDuplicates(["order_id", "order_item_id"])


def clean_products(df):
    df = trim_all(df).select(
        F.col("product_id"), F.col("product_category_name"),
        tcast("product_photos_qty", "INT").alias("photos_qty"),
        tcast("product_weight_g", "INT").alias("weight_g"),
        tcast("product_length_cm", "INT").alias("length_cm"),
        tcast("product_height_cm", "INT").alias("height_cm"),
        tcast("product_width_cm", "INT").alias("width_cm"))
    df = df.filter(F.col("product_id").isNotNull() & (F.col("product_id") != ""))
    return df.dropDuplicates(["product_id"])


def clean_translation(df):
    df = trim_all(df).filter(F.col("product_category_name").isNotNull()
                             & F.col("product_category_name_english").isNotNull())
    return df.dropDuplicates(["product_category_name"])


CLEANERS = {"orders": clean_orders, "order_items": clean_order_items,
            "products": clean_products, "translation": clean_translation}


def quality_gate(stats: dict, max_drop_pct: float) -> None:
    failed = {k: v for k, v in stats.items() if v["drop_pct"] > max_drop_pct}
    if failed:
        detail = "; ".join(f"{k}: dropped {v['dropped']}/{v['raw']} rows ({v['drop_pct']}%)"
                           for k, v in failed.items())
        raise QualityGateError(
            f"Quality gate failed (max_drop_pct={max_drop_pct}): {detail}. "
            f"No tables were written.")


def build(spark: SparkSession, base: str, max_drop_pct: float):
    raw = {k: read_source(spark, base, k) for k in FILES}
    clean, stats = {}, {}
    for k, df in raw.items():
        c = CLEANERS[k](df)  # no .cache(): not supported on serverless
        n_raw, n_clean = df.count(), c.count()
        dropped = n_raw - n_clean
        stats[k] = {"raw": n_raw, "clean": n_clean, "dropped": dropped,
                    "drop_pct": round(100.0 * dropped / n_raw, 2) if n_raw else 100.0}
        clean[k] = c
    quality_gate(stats, max_drop_pct)

    products = (clean["products"].join(clean["translation"], "product_category_name", "left")
                .withColumnRenamed("product_category_name_english", "category_name_english")
                .withColumnRenamed("product_category_name", "category_name")
                .withColumn("_ingested_at", F.current_timestamp()))
    orders = (clean["order_items"].join(clean["orders"], "order_id", "inner")
              .withColumn("_ingested_at", F.current_timestamp()))
    stats["orders_table"] = {"rows": orders.count()}
    stats["products_table"] = {"rows": products.count()}
    return orders, products, stats


# ---------------------------------------------------------------- load
def write_table(df: DataFrame, fqn: str) -> None:
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
       .saveAsTable(fqn))


def main(argv=None) -> dict:
    args = parse_args(argv)
    spark = SparkSession.builder.getOrCreate()
    base = input_base(args)
    print(f"Reading from {base}")
    orders, products, stats = build(spark, base, args.max_drop_pct)
    if not args.dry_run:
        # Both tables are written only after every check passes.
        write_table(orders, f"{args.catalog}.{args.schema}.orders_table")
        write_table(products, f"{args.catalog}.{args.schema}.products_table")
    print(json.dumps({"status": "SUCCESS", "dry_run": args.dry_run, "stats": stats}, indent=2))
    return stats


if __name__ == "__main__":
    main()
