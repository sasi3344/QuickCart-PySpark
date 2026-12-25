"""
Mission 9 - End-to-End Automated QuickCart PySpark Pipeline.

Executes all required stages in sequence:
   1. Initialise configuration & logging
   2. Generate / load raw datasets (>= 100,000 order lines)
   3. Start SparkSession
   4. Ingest CSV datasets with explicit schemas
   5. Inspect schemas, row counts, malformed records, nulls
   6. Validate data quality across all five datasets
   7. Clean & standardise records
   8. Quarantine rejected records with reasons
   9. Transform metrics (gross_amount, discount_amount, net_sales, calendar cols)
  10. Integrate all five datasets safely (zero row multiplication)
  11. Compute business aggregations
  12. Compute window-function rankings, running totals, latest customer orders
  13. Export all 13 business & exception CSV reports
  14. Write & read-back verify partitioned Parquet outputs + processed zones
  15. Execute Spark SQL analytics & ranking cross-verification
  16. Run performance troubleshooting lab (T01, T02, T03/T07, T05, T08)
  17. Run advanced engineering extensions (A1 SCD Type 2, A2 Incremental Watermark)
  18. Run end-to-end reconciliation checks
  19. Generate Matplotlib visualisations & save execution summary + logs

Idempotency: Rerunning the pipeline with the same inputs overwrites outputs
cleanly without creating duplicate rows or stale partition files.
"""

from __future__ import annotations

import json
import logging
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict

from src.aggregations import build_aggregations
from src.config import PipelineConfig
from src.data_generator import generate_all_datasets
from src.data_quality import run_data_quality
from src.extensions import run_a1_scd_type2_demo, run_a2_incremental_watermark_demo
from src.ingestion import ingest_all_datasets
from src.joins import integrate_datasets
from src.performance import run_performance_lab
from src.reconciliation import run_reconciliation
from src.spark_session import create_spark_session
from src.sql_analytics import run_sql_analytics
from src.storage import (
    export_small_csv,
    write_and_verify_parquet_outputs,
    write_processed_zones,
)
from src.transformations import enrich_order_metrics
from src.window_functions import compute_window_analytics

logger = logging.getLogger("quickcart.pipeline")


def setup_logging(log_path: Path, batch_id: str) -> None:
    """Configure dual console + file logging for repeatable pipeline observability."""
    log_path.parent.mkdir(parents=True, exist_ok=True)
    root = logging.getLogger("quickcart")
    root.setLevel(logging.INFO)
    root.handlers.clear()

    fmt = logging.Formatter(
        fmt=f"%(asctime)s | %(levelname)-7s | {batch_id} | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    fh = logging.FileHandler(log_path, mode="a", encoding="utf-8")
    fh.setFormatter(fmt)
    root.addHandler(fh)

    ch = logging.StreamHandler(sys.stdout)
    ch.setFormatter(fmt)
    root.addHandler(ch)


def generate_business_charts(config: PipelineConfig) -> None:
    """Create presentation-ready charts from SMALL aggregated CSV outputs."""
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        import pandas as pd
    except Exception as exc:
        logger.warning("Skipping chart generation (matplotlib/pandas unavailable): %s", exc)
        return

    charts_dir = config.paths.charts_dir
    charts_dir.mkdir(parents=True, exist_ok=True)
    br_dir = config.paths.business_reports_dir

    plt.style.use("seaborn-v0_8-whitegrid")

    # 1. Monthly Net Sales Trend
    monthly = pd.read_csv(br_dir / "monthly_net_sales.csv")
    fig, ax = plt.subplots(figsize=(10, 4.8))
    ax.plot(monthly["order_month"], monthly["net_sales"] / 1e6, marker="o", linewidth=2.4, color="#1f6feb")
    ax.fill_between(monthly["order_month"], monthly["net_sales"] / 1e6, alpha=0.14, color="#1f6feb")
    ax.set_title("QuickCart Monthly Net Sales Trend (2025)", fontsize=13, fontweight="bold")
    ax.set_xlabel("Order Month")
    ax.set_ylabel("Net Sales (INR Millions)")
    plt.xticks(rotation=45)
    fig.tight_layout()
    fig.savefig(charts_dir / "monthly_net_sales.png", dpi=140)
    plt.close(fig)

    # 2. Revenue by Category
    cat = pd.read_csv(br_dir / "revenue_by_category.csv").sort_values("net_sales", ascending=True)
    fig, ax = plt.subplots(figsize=(9.5, 5))
    ax.barh(cat["category"], cat["net_sales"] / 1e6, color="#0e7490")
    ax.set_title("Revenue by Product Category", fontsize=13, fontweight="bold")
    ax.set_xlabel("Net Sales (INR Millions)")
    fig.tight_layout()
    fig.savefig(charts_dir / "revenue_by_category.png", dpi=140)
    plt.close(fig)

    # 3. Revenue by Sales Channel
    ch = pd.read_csv(br_dir / "revenue_by_channel.csv")
    fig, ax = plt.subplots(figsize=(6.8, 4.8))
    colors = ["#2563eb", "#16a34a"]
    bars = ax.bar(ch["channel"], ch["net_sales"] / 1e6, color=colors[: len(ch)], width=0.5)
    for bar, share in zip(bars, ch["revenue_share_pct"]):
        ax.text(
            bar.get_x() + bar.get_width() / 2,
            bar.get_height(),
            f"{share:.1f}%",
            ha="center", va="bottom", fontweight="bold",
        )
    ax.set_title("Revenue Share by Sales Channel", fontsize=13, fontweight="bold")
    ax.set_ylabel("Net Sales (INR Millions)")
    fig.tight_layout()
    fig.savefig(charts_dir / "revenue_by_channel.png", dpi=140)
    plt.close(fig)

    # 4. City Skew Distribution (T01 evidence)
    skew_csv = config.paths.performance_dir / "t01_city_distribution.csv"
    if skew_csv.exists():
        sk = pd.read_csv(skew_csv).sort_values("row_count", ascending=True)
        fig, ax = plt.subplots(figsize=(9.5, 5.2))
        bar_colors = ["#dc2626" if i == len(sk) - 1 else "#64748b" for i in range(len(sk))]
        ax.barh(sk["city"], sk["row_count"], color=bar_colors)
        ax.set_title("Order-Line Distribution by City (T01 Data Skew Evidence)", fontsize=13, fontweight="bold")
        ax.set_xlabel("Clean Order-Line Rows")
        fig.tight_layout()
        fig.savefig(charts_dir / "city_skew_distribution.png", dpi=140)
        plt.close(fig)

    # 5. Payment Status Distribution
    pay = pd.read_csv(br_dir / "payment_status_summary.csv")
    fig, ax = plt.subplots(figsize=(7.5, 4.8))
    ax.bar(pay["payment_status"], pay["payment_records"], color="#7c3aed", width=0.55)
    ax.set_title("Payment Records by Status", fontsize=13, fontweight="bold")
    ax.set_ylabel("Record Count")
    fig.tight_layout()
    fig.savefig(charts_dir / "payment_status_summary.png", dpi=140)
    plt.close(fig)

    logger.info("Saved presentation charts to %s", charts_dir)


def run_pipeline(config: PipelineConfig) -> Dict[str, Any]:
    """Execute the full end-to-end QuickCart PySpark pipeline."""
    config.paths.ensure_dirs()
    log_path = config.paths.logs_dir / "pipeline.log"
    setup_logging(log_path, config.batch_id)

    t_start = time.perf_counter()
    started_utc = datetime.now(timezone.utc).isoformat()
    logger.info("============================================================")
    logger.info("Starting QuickCart PySpark Pipeline | batch_id=%s", config.batch_id)
    logger.info("============================================================")

    summary: Dict[str, Any] = {
        "batch_id": config.batch_id,
        "started_utc": started_utc,
        "status": "RUNNING",
        "stage_timings_sec": {},
    }

    spark = None
    try:
        # Stage 1-2: Ensure raw datasets exist (or regenerate if requested)
        t0 = time.perf_counter()
        raw_missing = any(not p.exists() for p in config.raw_files().values())
        if config.regenerate_raw or raw_missing:
            summary["data_generation"] = generate_all_datasets(config)
        else:
            logger.info("Raw CSV datasets already exist; skipping generation (use --regenerate-raw to rebuild).")
        summary["stage_timings_sec"]["data_generation"] = round(time.perf_counter() - t0, 2)

        # Stage 3: SparkSession creation
        t0 = time.perf_counter()
        spark = create_spark_session(config.spark, app_name_override=f"{config.spark.app_name}_{config.batch_id}")
        summary["spark_version"] = spark.version
        summary["stage_timings_sec"]["spark_init"] = round(time.perf_counter() - t0, 2)

        # Stage 4-5: Ingest CSVs with explicit schemas
        t0 = time.perf_counter()
        raw_dfs, ingestion_stats = ingest_all_datasets(spark, config, save_stats=True)
        summary["ingestion_row_counts"] = {k: v["row_count"] for k, v in ingestion_stats.items()}
        summary["stage_timings_sec"]["ingestion"] = round(time.perf_counter() - t0, 2)

        # Stage 6-8: Data quality, cleansing, quarantine
        t0 = time.perf_counter()
        dq = run_data_quality(spark, raw_dfs, config)
        summary["data_quality"] = {
            ds: dq.quality_metrics[ds]
            for ds in ("orders", "customers", "products", "payments", "deliveries")
        }
        summary["orders_rejected_by_category"] = dq.quality_metrics["orders_rejected_by_category"]
        summary["stage_timings_sec"]["data_quality"] = round(time.perf_counter() - t0, 2)

        # Cache clean DataFrames reused across integration, metrics, SQL, storage, and performance lab
        dq.clean_orders.cache()
        dq.clean_customers.cache()
        dq.clean_products.cache()
        dq.clean_payments.cache()
        dq.clean_deliveries.cache()

        # Stage 9: Financial & temporal transformations
        t0 = time.perf_counter()
        orders_enriched = enrich_order_metrics(dq.clean_orders).cache()
        summary["stage_timings_sec"]["transformations"] = round(time.perf_counter() - t0, 2)

        # Stage 10: Multi-source integration (zero row multiplication)
        t0 = time.perf_counter()
        integ = integrate_datasets(
            orders_enriched,
            dq.clean_customers,
            dq.clean_products,
            dq.clean_payments,
            dq.clean_deliveries,
        )
        integ.integrated_orders.cache()
        summary["join_checks"] = integ.join_checks
        summary["stage_timings_sec"]["integration"] = round(time.perf_counter() - t0, 2)

        # Stage 11: Business aggregations
        t0 = time.perf_counter()
        aggs = build_aggregations(
            integ.integrated_orders,
            dq.clean_payments,
            dq.clean_deliveries,
        )
        summary["stage_timings_sec"]["aggregations"] = round(time.perf_counter() - t0, 2)

        # Stage 12: Window functions
        t0 = time.perf_counter()
        wins = compute_window_analytics(
            aggs.product_performance,
            aggs.customer_performance,
            aggs.daily_sales,
            aggs.order_level_facts,
        )
        summary["stage_timings_sec"]["window_functions"] = round(time.perf_counter() - t0, 2)

        # Stage 13: Export all 13 business & exception CSV reports
        t0 = time.perf_counter()
        br_dir = config.paths.business_reports_dir
        export_small_csv(aggs.daily_sales, br_dir / "daily_net_sales.csv")
        export_small_csv(aggs.monthly_sales, br_dir / "monthly_net_sales.csv")
        export_small_csv(aggs.category_revenue, br_dir / "revenue_by_category.csv")
        export_small_csv(aggs.channel_revenue, br_dir / "revenue_by_channel.csv")
        export_small_csv(wins.top_10_products_per_category, br_dir / "top_10_products_per_category.csv")
        export_small_csv(wins.top_10_customers_per_city, br_dir / "top_10_customers_per_city.csv")
        export_small_csv(wins.running_daily_revenue, br_dir / "running_daily_revenue.csv")
        export_small_csv(wins.latest_customer_order, br_dir / "latest_customer_order.csv")
        export_small_csv(aggs.customer_performance, br_dir / "customer_summary.csv")
        export_small_csv(aggs.product_performance, br_dir / "product_performance.csv")
        export_small_csv(aggs.payment_status_summary, br_dir / "payment_status_summary.csv")
        export_small_csv(integ.missing_payments, br_dir / "missing_payments_report.csv")
        export_small_csv(integ.unmatched_payments, br_dir / "unmatched_orphan_payments_report.csv")
        export_small_csv(integ.multi_payment_orders, br_dir / "multi_payment_orders_report.csv")
        export_small_csv(integ.missing_customers, br_dir / "missing_customers_report.csv")
        export_small_csv(integ.missing_products, br_dir / "missing_products_report.csv")
        export_small_csv(integ.missing_deliveries, br_dir / "missing_deliveries_report.csv")
        export_small_csv(integ.unmatched_deliveries, br_dir / "unmatched_orphan_deliveries_report.csv")
        export_small_csv(aggs.delivery_duration_by_courier, br_dir / "delivery_duration_by_courier.csv")
        export_small_csv(aggs.delivery_duration_by_city, br_dir / "delivery_duration_by_city.csv")
        export_small_csv(aggs.delivery_status_summary, br_dir / "delivery_status_summary.csv")
        export_small_csv(dq.quality_summary_df, br_dir / "data_quality_issues_summary.csv")
        summary["stage_timings_sec"]["business_csv_exports"] = round(time.perf_counter() - t0, 2)

        # Stage 14: Partitioned Parquet outputs + processed zones + read-back verification
        t0 = time.perf_counter()
        parquet_targets = {
            "clean_orders": (dq.clean_orders, ["order_month"], "order_month", None),
            "integrated_orders": (integ.integrated_orders, ["order_month"], "order_month", None),
            "daily_revenue": (wins.running_daily_revenue, None, None, 1),
            "monthly_revenue": (aggs.monthly_sales, None, None, 1),
            "product_performance": (aggs.product_performance, None, None, 1),
            "customer_performance": (aggs.customer_performance, None, None, 1),
            "payment_summary": (aggs.payment_status_summary, None, None, 1),
            "delivery_summary": (aggs.delivery_status_summary, None, None, 1),
        }
        pq_verif = write_and_verify_parquet_outputs(spark, config, parquet_targets)
        write_processed_zones(
            config,
            clean_dfs={
                "orders": dq.clean_orders,
                "customers": dq.clean_customers,
                "products": dq.clean_products,
                "payments": dq.clean_payments,
                "deliveries": dq.clean_deliveries,
            },
            rejected_dfs={
                "orders": dq.rejected_orders,
                "customers": dq.rejected_customers,
                "products": dq.rejected_products,
                "payments": dq.rejected_payments,
                "deliveries": dq.rejected_deliveries,
            },
            integrated_df=integ.integrated_orders,
        )
        summary["parquet_verification_all_match"] = all(v["row_count_match"] for v in pq_verif.values())
        summary["stage_timings_sec"]["parquet_storage"] = round(time.perf_counter() - t0, 2)

        # Stage 15: Spark SQL analytics & ranking verification
        if config.run_sql_analytics:
            t0 = time.perf_counter()
            sql_views = {
                "orders_clean": dq.clean_orders,
                "orders_integrated": integ.integrated_orders,
                "customers_clean": dq.clean_customers,
                "products_clean": dq.clean_products,
                "payments_clean": dq.clean_payments,
                "deliveries_clean": dq.clean_deliveries,
                "dq_summary": dq.quality_summary_df,
                "payment_reconciliation": integ.payment_reconciliation,
                "delivery_reconciliation": integ.delivery_reconciliation,
            }
            summary["sql_analytics"] = run_sql_analytics(
                spark, config, sql_views,
                wins.top_10_products_per_category,
                wins.top_10_customers_per_city,
            )
            summary["stage_timings_sec"]["sql_analytics"] = round(time.perf_counter() - t0, 2)

        # Stage 16: Performance investigation & troubleshooting lab
        if config.run_performance_lab:
            t0 = time.perf_counter()
            summary["performance_lab"] = run_performance_lab(
                spark, config, orders_enriched, dq.clean_products, dq.clean_payments
            )
            summary["stage_timings_sec"]["performance_lab"] = round(time.perf_counter() - t0, 2)

        # Stage 17: Advanced engineering extensions (A1 SCD2 & A2 Incremental Watermark)
        if config.run_extensions:
            t0 = time.perf_counter()
            a1 = run_a1_scd_type2_demo(spark, config, dq.clean_customers)
            a2 = run_a2_incremental_watermark_demo(spark, config, dq.clean_orders)
            summary["extensions"] = {"A1_SCD2": a1, "A2_Incremental": a2}
            summary["stage_timings_sec"]["extensions"] = round(time.perf_counter() - t0, 2)

        # Stage 18: End-to-end reconciliation report
        t0 = time.perf_counter()
        recon = run_reconciliation(spark, config, dq, integ, pq_verif)
        summary["reconciliation_passed"] = recon["all_checks_passed"]
        summary["stage_timings_sec"]["reconciliation"] = round(time.perf_counter() - t0, 2)

        # Stage 19: Matplotlib visualisations
        t0 = time.perf_counter()
        generate_business_charts(config)
        summary["stage_timings_sec"]["charts"] = round(time.perf_counter() - t0, 2)

        summary["status"] = "SUCCESS"
        summary["total_duration_sec"] = round(time.perf_counter() - t_start, 2)
        summary["completed_utc"] = datetime.now(timezone.utc).isoformat()

        # Persist final execution summary
        (config.paths.logs_dir / "execution_summary.json").write_text(
            json.dumps(summary, indent=2), encoding="utf-8"
        )

        # Unpersist cached DataFrames
        for cached_df in (
            dq.clean_orders, dq.clean_customers, dq.clean_products,
            dq.clean_payments, dq.clean_deliveries, orders_enriched, integ.integrated_orders,
        ):
            cached_df.unpersist()

        logger.info("============================================================")
        logger.info(
            "PIPELINE COMPLETED SUCCESSFULLY | duration=%.2fs | recon_pass=%s | parquet_match=%s",
            summary["total_duration_sec"],
            summary["reconciliation_passed"],
            summary["parquet_verification_all_match"],
        )
        logger.info("============================================================")
        return summary

    except Exception as exc:
        summary["status"] = "FAILED"
        summary["error"] = f"{type(exc).__name__}: {exc}"
        summary["total_duration_sec"] = round(time.perf_counter() - t_start, 2)
        (config.paths.logs_dir / "execution_summary.json").write_text(
            json.dumps(summary, indent=2), encoding="utf-8"
        )
        logger.exception("Pipeline failed!")
        raise
    finally:
        if spark is not None:
            spark.stop()
            logger.info("SparkSession stopped cleanly.")
