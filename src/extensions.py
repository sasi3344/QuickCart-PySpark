"""
Advanced Engineering Extensions (Two Required by PDF Page 4):

  A1 - Slowly Changing Dimension (SCD Type 2)
       Tracks historical changes to customer attributes (`city` and
       `customer_segment`) using:
         - customer_id
         - customer_name, email, city, customer_segment, registration_date
         - effective_start_date
         - effective_end_date (9999-12-31 for current record)
         - is_current (boolean)
         - version_num (int)
       Demonstrates unchanged customers, updated customers (old row closed,
       new row inserted!), and brand-new customers.

  A2 - Incremental Processing with Watermark / Checkpoint
       Demonstrates two batches:
         - Batch 1: Full historical baseline watermark (max order_date)
         - Batch 2: New daily orders on (watermark + 1 day) PLUS replay of
                    already-processed orders
         - Only records with order_date > watermark (or unseen keys) advance
           the state, batch execution metadata is persisted to JSON, and
           rerunning Batch 2 produces ZERO duplicate rows (idempotent merge!).
"""

from __future__ import annotations

import json
import logging
import shutil
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Dict

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src.config import PipelineConfig
from src.storage import export_small_csv, safe_write_parquet

logger = logging.getLogger("quickcart.extensions")

OPEN_END_DATE = date(9999, 12, 31)


def apply_scd_type2(
    existing_dim: DataFrame,
    incoming_updates: DataFrame,
    effective_date: str,
) -> DataFrame:
    """
    Pure PySpark SCD Type 2 merge tracking changes to `city` and `customer_segment`.

    Algorithm:
      1. Split existing dimension into `historical` (is_current=False) and `active` (is_current=True).
      2. Compare incoming snapshot against `active` on tracked attributes (city, customer_segment).
      3. Unchanged active rows remain untouched.
      4. Changed active rows:
           - Close old row: effective_end_date = effective_date - 1 day, is_current = False.
           - Insert new row: effective_start_date = effective_date, effective_end_date = 9999-12-31,
             is_current = True, version_num = old_version + 1.
      5. Brand-new customers inserted with version_num = 1, is_current = True.
    """
    eff_dt_col = F.to_date(F.lit(effective_date))
    prev_dt_col = F.date_sub(eff_dt_col, 1)

    historical = existing_dim.filter(~F.col("is_current"))
    active = existing_dim.filter(F.col("is_current"))

    inc = incoming_updates.select(
        "customer_id", "customer_name", "email", "city", "customer_segment", "registration_date"
    )

    joined = active.alias("a").join(inc.alias("i"), on="customer_id", how="full_outer")

    # Case 1: Active row not in incoming OR tracked attributes unchanged
    unchanged = (
        joined.filter(
            F.col("a.customer_id").isNotNull()
            & (
                F.col("i.customer_id").isNull()
                | (
                    (F.coalesce(F.col("a.city"), F.lit("")) == F.coalesce(F.col("i.city"), F.lit("")))
                    & (
                        F.coalesce(F.col("a.customer_segment"), F.lit(""))
                        == F.coalesce(F.col("i.customer_segment"), F.lit(""))
                    )
                )
            )
        )
        .select("a.*")
    )

    # Case 2: Changed tracked attributes -> close old version
    changed_filter = (
        F.col("a.customer_id").isNotNull()
        & F.col("i.customer_id").isNotNull()
        & (
            (F.coalesce(F.col("a.city"), F.lit("")) != F.coalesce(F.col("i.city"), F.lit("")))
            | (
                F.coalesce(F.col("a.customer_segment"), F.lit(""))
                != F.coalesce(F.col("i.customer_segment"), F.lit(""))
            )
        )
    )
    closed_versions = (
        joined.filter(changed_filter)
        .select(
            F.col("a.customer_id"),
            F.col("a.customer_name"),
            F.col("a.email"),
            F.col("a.city"),
            F.col("a.customer_segment"),
            F.col("a.registration_date"),
            F.col("a.effective_start_date"),
            prev_dt_col.alias("effective_end_date"),
            F.lit(False).alias("is_current"),
            F.col("a.version_num"),
        )
    )

    new_versions = (
        joined.filter(changed_filter)
        .select(
            F.col("i.customer_id"),
            F.col("i.customer_name"),
            F.col("i.email"),
            F.col("i.city"),
            F.col("i.customer_segment"),
            F.col("i.registration_date"),
            eff_dt_col.alias("effective_start_date"),
            F.lit(OPEN_END_DATE).cast("date").alias("effective_end_date"),
            F.lit(True).alias("is_current"),
            (F.col("a.version_num") + F.lit(1)).alias("version_num"),
        )
    )

    # Case 3: Brand-new customer
    brand_new = (
        joined.filter(F.col("a.customer_id").isNull() & F.col("i.customer_id").isNotNull())
        .select(
            F.col("i.customer_id"),
            F.col("i.customer_name"),
            F.col("i.email"),
            F.col("i.city"),
            F.col("i.customer_segment"),
            F.col("i.registration_date"),
            eff_dt_col.alias("effective_start_date"),
            F.lit(OPEN_END_DATE).cast("date").alias("effective_end_date"),
            F.lit(True).alias("is_current"),
            F.lit(1).alias("version_num"),
        )
    )

    return (
        historical
        .unionByName(unchanged)
        .unionByName(closed_versions)
        .unionByName(new_versions)
        .unionByName(brand_new)
    )


def run_a1_scd_type2_demo(
    spark: SparkSession,
    config: PipelineConfig,
    clean_customers: DataFrame,
) -> Dict[str, Any]:
    """Demonstrate SCD Type 2 customer history across city & segment changes."""
    logger.info("Running Extension A1 - SCD Type 2 Customer History...")

    # Initialize Day 0 SCD2 table from clean_customers
    init_dim = (
        clean_customers
        .withColumn("effective_start_date", F.to_date(F.lit("2025-01-01")))
        .withColumn("effective_end_date", F.lit(OPEN_END_DATE).cast("date"))
        .withColumn("is_current", F.lit(True))
        .withColumn("version_num", F.lit(1))
    )

    init_count = init_dim.count()

    # Pick 5 real customers to change city and/or segment, plus 2 brand-new customers
    sample_custs = [r.asDict() for r in clean_customers.orderBy("customer_id").limit(5).collect()]
    changed_rows = []
    changed_ids = []
    new_cities = ["Bengaluru", "Pune", "Hyderabad", "Chennai", "Kolkata"]
    new_segments = ["VIP", "Prime", "VIP", "Prime", "VIP"]
    for idx, c in enumerate(sample_custs):
        changed_ids.append(c["customer_id"])
        target_city = new_cities[idx] if new_cities[idx] != c["city"] else "Ahmedabad"
        changed_rows.append((
            c["customer_id"], c["customer_name"], c["email"],
            target_city, new_segments[idx], c["registration_date"],
        ))
    # Add 2 brand-new customers
    changed_rows.append(("CUST-NEW001", "Raghav Menon", "raghav.menon@gmail.com", "Kochi", "New", date(2026, 1, 2)))
    changed_rows.append(("CUST-NEW002", "Meenakshi Iyer", "meenakshi.iyer@yahoo.in", "Mumbai", "Prime", date(2026, 1, 2)))

    incoming_df = spark.createDataFrame(
        changed_rows,
        schema=clean_customers.schema,
    )

    updated_dim = apply_scd_type2(init_dim, incoming_df, effective_date="2026-01-02")

    # Persist Parquet & sample audit CSV
    out_dir = config.paths.scd2_dir
    safe_write_parquet(updated_dim, out_dir / "dim_customers_scd2", coalesce_n=2)

    demo_sample = (
        updated_dim
        .filter(F.col("customer_id").isin(changed_ids + ["CUST-NEW001", "CUST-NEW002"]))
        .orderBy("customer_id", "version_num")
    )
    export_small_csv(demo_sample, out_dir / "scd2_change_history_sample.csv")

    final_total = updated_dim.count()
    final_current = updated_dim.filter(F.col("is_current")).count()
    final_historical = updated_dim.filter(~F.col("is_current")).count()

    result = {
        "extension": "A1_SCD_TYPE_2",
        "initial_customers": init_count,
        "changed_customers_simulated": len(changed_ids),
        "new_customers_added": 2,
        "final_total_versions": final_total,
        "final_current_rows": final_current,
        "final_closed_historical_rows": final_historical,
        "sample_changed_ids": changed_ids,
        "sample_history_csv": str(out_dir / "scd2_change_history_sample.csv"),
    }
    (out_dir / "scd2_summary.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    logger.info(
        "A1 SCD2 complete | init=%d | final_rows=%d | current=%d | historical=%d",
        init_count, final_total, final_current, final_historical,
    )
    return result


def _merge_incremental_batch(
    target_path: Path,
    incoming_batch: DataFrame,
    watermark_str: str,
) -> tuple[int, int, str]:
    """
    Idempotently merge only records newer than watermark (and deduplicate by
    (order_id, product_id) so rerunning the exact same batch adds 0 duplicates).
    """
    spark = incoming_batch.sparkSession
    wm_date = F.to_date(F.lit(watermark_str))

    new_records = incoming_batch.filter(F.col("order_date") > wm_date)
    new_count = new_records.count()

    if target_path.exists():
        existing = spark.read.parquet(str(target_path))
        combined = existing.unionByName(new_records)
    else:
        combined = new_records

    # Deduplicate on business key (order_id, product_id) keeping deterministic row
    dedup_w = Window.partitionBy("order_id", "product_id").orderBy(
        F.col("order_date").desc(), F.col("batch_id").desc()
    )
    merged = (
        combined
        .withColumn("_rn", F.row_number().over(dedup_w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    tmp_path = target_path.parent / (target_path.name + "_staging")
    if tmp_path.exists():
        shutil.rmtree(tmp_path)
    merged.coalesce(2).write.mode("overwrite").parquet(str(tmp_path))

    # Materialize clean swap on local filesystem
    final_df = spark.read.parquet(str(tmp_path))
    final_count = final_df.count()
    max_dt_row = final_df.agg(F.max("order_date")).first()[0]
    new_wm = max_dt_row.isoformat() if max_dt_row else watermark_str

    if target_path.exists():
        shutil.rmtree(target_path)
    shutil.move(str(tmp_path), str(target_path))

    return new_count, final_count, new_wm


def run_a2_incremental_watermark_demo(
    spark: SparkSession,
    config: PipelineConfig,
    clean_orders: DataFrame,
) -> Dict[str, Any]:
    """
    Demonstrate A2 Incremental Processing with watermark & idempotent Batch 2 rerun.
    """
    logger.info("Running Extension A2 - Incremental Processing with Watermark...")
    inc_dir = config.paths.incremental_dir
    inc_dir.mkdir(parents=True, exist_ok=True)
    target_table = inc_dir / "orders_incremental_store"
    state_file = inc_dir / "watermark_state.json"
    history_file = inc_dir / "batch_execution_log.json"

    if target_table.exists():
        shutil.rmtree(target_table)

    # Batch 1: baseline seeded from clean_orders (add batch_id)
    batch1_df = clean_orders.withColumn("batch_id", F.lit("BATCH_001"))
    b1_rows = batch1_df.count()
    max_b1_dt = batch1_df.agg(F.max("order_date")).first()[0]
    watermark_b1 = max_b1_dt.isoformat()

    safe_write_parquet(batch1_df, target_table, coalesce_n=2)
    batch_log = [
        {
            "batch_id": "BATCH_001",
            "status": "SUCCESS",
            "watermark_before": None,
            "rows_received": b1_rows,
            "rows_accepted_after_wm": b1_rows,
            "store_rows_after_merge": b1_rows,
            "watermark_after": watermark_b1,
        }
    ]

    # Batch 2: contains 3 new daily orders (watermark + 1 day) + 2 duplicate replays from Batch 1
    next_dt = max_b1_dt + timedelta(days=1)
    sample_b1_custs = [r["customer_id"] for r in clean_orders.select("customer_id").distinct().limit(3).collect()]
    sample_b1_prods = [r["product_id"] for r in clean_orders.select("product_id").distinct().limit(3).collect()]
    replay_rows = [
        (r["order_id"], r["order_date"], r["customer_id"], r["product_id"], r["quantity"],
         r["unit_price"], r["discount"], r["channel"], r["city"], r["order_month"], "BATCH_002")
        for r in clean_orders.limit(2).collect()
    ]
    new_day_rows = [
        ("ORD-INC-90001", next_dt, sample_b1_custs[0], sample_b1_prods[0], 2, 1499.0, 100.0, "Mobile App", "Mumbai", next_dt.strftime("%Y-%m"), "BATCH_002"),
        ("ORD-INC-90002", next_dt, sample_b1_custs[1], sample_b1_prods[1], 1, 2999.0, 0.0, "Website", "Bengaluru", next_dt.strftime("%Y-%m"), "BATCH_002"),
        ("ORD-INC-90003", next_dt, sample_b1_custs[2], sample_b1_prods[2], 3, 799.0, 150.0, "Mobile App", "Delhi", next_dt.strftime("%Y-%m"), "BATCH_002"),
    ]
    batch2_df = spark.createDataFrame(new_day_rows + replay_rows, schema=batch1_df.schema)
    b2_received = batch2_df.count()

    b2_new_cnt, b2_store_after, watermark_b2 = _merge_incremental_batch(
        target_table, batch2_df, watermark_b1
    )
    batch_log.append({
        "batch_id": "BATCH_002",
        "status": "SUCCESS",
        "watermark_before": watermark_b1,
        "rows_received": b2_received,
        "rows_accepted_after_wm": b2_new_cnt,
        "store_rows_after_merge": b2_store_after,
        "watermark_after": watermark_b2,
    })

    # Batch 2 RERUN: exact same Batch 2 replayed against updated watermark -> 0 new rows, 0 duplicates!
    b2_rerun_new, b2_rerun_after, watermark_b2_rerun = _merge_incremental_batch(
        target_table, batch2_df, watermark_b2
    )
    batch_log.append({
        "batch_id": "BATCH_002_RERUN",
        "status": "SUCCESS_IDEMPOTENT",
        "watermark_before": watermark_b2,
        "rows_received": b2_received,
        "rows_accepted_after_wm": b2_rerun_new,
        "store_rows_after_merge": b2_rerun_after,
        "watermark_after": watermark_b2_rerun,
    })

    state = {
        "pipeline_name": "QuickCart_Incremental_Orders",
        "latest_watermark_order_date": watermark_b2_rerun,
        "latest_batch_id": "BATCH_002_RERUN",
        "total_rows_in_store": b2_rerun_after,
        "idempotent_rerun_verified": (b2_rerun_new == 0 and b2_rerun_after == b2_store_after),
    }
    state_file.write_text(json.dumps(state, indent=2), encoding="utf-8")
    history_file.write_text(json.dumps(batch_log, indent=2), encoding="utf-8")

    logger.info(
        "A2 Incremental complete | B1=%d | B2_new=%d (total=%d) | B2_rerun_new=%d (total=%d, idempotent=%s)",
        b1_rows, b2_new_cnt, b2_store_after, b2_rerun_new, b2_rerun_after, state["idempotent_rerun_verified"],
    )
    return {"state": state, "batch_log": batch_log}
