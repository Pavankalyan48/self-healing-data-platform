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
    p.add_argument("--overrides", help="path to source_overrides.json (reviewed, per-feed fixes)")
    # parse_known_args: notebooks pass extra argv we must ignore
    args, _ = p.parse_known_args(argv)
    return args


def input_base(args) -> str:
    if args.input_base:
        return args.input_base.rstrip("/")
    return (f"abfss://{args.container}@{args.storage_account}.dfs.core.windows.net/"
            f"{args.raw_prefix.strip('/')}")


# ---------------------------------------------------------------- extract
ALLOWED_DELIMITERS = [",", ";", "|", "\t"]


def load_overrides(path: str | None, raw_prefix: str) -> dict:
    """Declarative, code-reviewed source fixes, keyed by input prefix then file key:
    {"overrides": {"<raw_prefix>": {"<file_key>": {"delimiter": ";",
                                                   "column_aliases": {"incoming": "expected"}}}}}
    This is the ONLY thing the agent's approved fixes are allowed to change."""
    if not path:
        return {}
    with open(path) as f:
        data = json.load(f)
    per_prefix = (data.get("overrides") or {}).get(raw_prefix.strip("/"), {})
    for key, ov in per_prefix.items():
        if key not in FILES:
            raise ValueError(f"override for unknown file key {key!r}")
        if ov.get("delimiter", ",") not in ALLOWED_DELIMITERS:
            raise ValueError(f"delimiter {ov.get('delimiter')!r} not allowed")
    return per_prefix


def read_source(spark: SparkSession, base: str, key: str, override: dict | None = None) -> DataFrame:
    path = f"{base}/{FILES[key]}"
    ov = override or {}
    df = (spark.read.option("header", True).option("inferSchema", False)
          .option("sep", ov.get("delimiter", ","))
          .option("quote", '"').option("escape", '"').option("multiLine", True)
          .csv(path))
    for incoming, expected in (ov.get("column_aliases") or {}).items():
        if incoming in df.columns and expected not in df.columns:
            df = df.withColumnRenamed(incoming, expected)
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


# Reject rules run on the trimmed RAW strings: a row is dropped if ANY rule matches. The same
# rules produce the per-reason counts in the quality-gate error, so failures say WHICH column
# broke and HOW (blank vs. not castable), which is what an on-call engineer (or the agent) needs.
def _blank(c):
    return f"(`{c}` IS NULL OR `{c}` = '')"


def _not_castable(c, typ):
    return f"(NOT {_blank(c)} AND try_cast(`{c}` AS {typ}) IS NULL)"


REJECT_RULES = {
    "orders": {
        "order_id is blank": _blank("order_id"),
        "order_purchase_timestamp is blank": _blank("order_purchase_timestamp"),
        "order_purchase_timestamp is not a valid TIMESTAMP":
            _not_castable("order_purchase_timestamp", "TIMESTAMP"),
    },
    "order_items": {
        "order_id is blank": _blank("order_id"),
        "order_item_id is blank": _blank("order_item_id"),
        "order_item_id is not a valid INT": _not_castable("order_item_id", "INT"),
        "product_id is blank": _blank("product_id"),
        "price is blank": _blank("price"),
        "price is not a valid DECIMAL(10,2)": _not_castable("price", "DECIMAL(10,2)"),
        "price is negative": "(try_cast(`price` AS DECIMAL(10,2)) < 0)",
    },
    "products": {"product_id is blank": _blank("product_id")},
    "translation": {
        "product_category_name is null": "(`product_category_name` IS NULL)",
        "product_category_name_english is null": "(`product_category_name_english` IS NULL)",
    },
}
DEDUPE_KEYS = {"orders": ["order_id"], "order_items": ["order_id", "order_item_id"],
               "products": ["product_id"], "translation": ["product_category_name"]}


def type_orders(df):
    return df.select(
        F.col("order_id"), F.col("customer_id"), F.lower("order_status").alias("order_status"),
        tcast("order_purchase_timestamp", "TIMESTAMP").alias("order_purchase_ts"),
        tcast("order_approved_at", "TIMESTAMP").alias("order_approved_ts"),
        tcast("order_delivered_customer_date", "TIMESTAMP").alias("order_delivered_ts"),
        tcast("order_estimated_delivery_date", "TIMESTAMP").alias("order_estimated_delivery_ts"))


def type_order_items(df):
    return df.select(
        F.col("order_id"), tcast("order_item_id", "INT").alias("order_item_id"),
        F.col("product_id"), F.col("seller_id"),
        tcast("shipping_limit_date", "TIMESTAMP").alias("shipping_limit_ts"),
        tcast("price", "DECIMAL(10,2)").alias("price"),
        tcast("freight_value", "DECIMAL(10,2)").alias("freight_value"))


def type_products(df):
    return df.select(
        F.col("product_id"), F.col("product_category_name"),
        tcast("product_photos_qty", "INT").alias("photos_qty"),
        tcast("product_weight_g", "INT").alias("weight_g"),
        tcast("product_length_cm", "INT").alias("length_cm"),
        tcast("product_height_cm", "INT").alias("height_cm"),
        tcast("product_width_cm", "INT").alias("width_cm"))


def type_translation(df):
    return df.select("product_category_name", "product_category_name_english")


TYPERS = {"orders": type_orders, "order_items": type_order_items,
          "products": type_products, "translation": type_translation}


def clean(key: str, raw: DataFrame):
    """Returns (clean_df, n_raw, n_clean, reasons{rule: rows_matched})."""
    t = trim_all(raw)
    rules = REJECT_RULES[key]
    any_reject = " OR ".join(rules.values())
    row = t.agg(F.count(F.lit(1)).alias("_n"),
                *[F.sum(F.when(F.expr(r), 1).otherwise(0)).alias(f"_r{i}")
                  for i, r in enumerate(rules.values())]).first()
    reasons = {name: int(row[f"_r{i}"] or 0) for i, name in enumerate(rules)}
    kept = t.filter(f"NOT ({any_reject})")
    out = TYPERS[key](kept).dropDuplicates(DEDUPE_KEYS[key])
    n_raw, n_kept, n_clean = int(row["_n"]), kept.count(), out.count()
    if n_kept > n_clean:
        reasons["duplicate key"] = n_kept - n_clean
    return out, n_raw, n_clean, {k: v for k, v in reasons.items() if v}


def pipeline_contract(max_drop_pct: float = 20.0) -> dict:
    """What the pipeline expects. Exposed read-only to the agent."""
    return {
        "input_files": FILES,
        "csv_format": {"delimiter": ",", "header": True, "quote": '"'},
        "required_columns": REQUIRED_COLUMNS,
        "reject_rules": {k: list(v) for k, v in REJECT_RULES.items()},
        "type_casts": {"orders": {"order_purchase_timestamp": "TIMESTAMP"},
                       "order_items": {"order_item_id": "INT", "price": "DECIMAL(10,2)",
                                       "freight_value": "DECIMAL(10,2)"},
                       "products": {"product_weight_g": "INT", "product_photos_qty": "INT"},
                       "note": "ID columns (order_id, product_id, customer_id, seller_id) are "
                               "read as strings and are never cast"},
        "source_overrides": "src/pipeline/source_overrides.json can set, per input prefix and "
                            "file, a 'delimiter' (one of , ; | TAB) and 'column_aliases' "
                            "{incoming_name: expected_name}. Approved code fixes edit only this file.",
        "quality_gate": f"run fails if more than {max_drop_pct}% of any file's rows match a "
                        "reject rule; the error lists the matching rules and row counts",
    }


def quality_gate(stats: dict, max_drop_pct: float) -> None:
    failed = {k: v for k, v in stats.items() if v.get("drop_pct", 0) > max_drop_pct}
    if failed:
        detail = "; ".join(
            f"{k}: dropped {v['dropped']}/{v['raw']} rows ({v['drop_pct']}%) "
            f"[reasons: {', '.join(f'{r}: {n}' for r, n in v['reasons'].items()) or 'unknown'}]"
            for k, v in failed.items())
        raise QualityGateError(
            f"Quality gate failed (max_drop_pct={max_drop_pct}): {detail}. "
            f"No tables were written.")


def build(spark: SparkSession, base: str, max_drop_pct: float, overrides: dict | None = None):
    overrides = overrides or {}
    raw = {k: read_source(spark, base, k, overrides.get(k)) for k in FILES}
    cleaned, stats = {}, {}
    for k, df in raw.items():
        c, n_raw, n_clean, reasons = clean(k, df)  # no .cache(): not supported on serverless
        dropped = n_raw - n_clean
        stats[k] = {"raw": n_raw, "clean": n_clean, "dropped": dropped,
                    "drop_pct": round(100.0 * dropped / n_raw, 2) if n_raw else 100.0,
                    "reasons": reasons}
        cleaned[k] = c
    quality_gate(stats, max_drop_pct)

    products = (cleaned["products"].join(cleaned["translation"], "product_category_name", "left")
                .withColumnRenamed("product_category_name_english", "category_name_english")
                .withColumnRenamed("product_category_name", "category_name")
                .withColumn("_ingested_at", F.current_timestamp()))
    orders = (cleaned["order_items"].join(cleaned["orders"], "order_id", "inner")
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
    overrides = load_overrides(args.overrides, args.raw_prefix)
    print(f"Reading from {base}" + (f" with source overrides {json.dumps(overrides)}" if overrides else ""))
    orders, products, stats = build(spark, base, args.max_drop_pct, overrides)
    if not args.dry_run:
        # Both tables are written only after every check passes.
        write_table(orders, f"{args.catalog}.{args.schema}.orders_table")
        write_table(products, f"{args.catalog}.{args.schema}.products_table")
    print(json.dumps({"status": "SUCCESS", "dry_run": args.dry_run, "stats": stats}, indent=2))
    return stats


if __name__ == "__main__":
    main()
