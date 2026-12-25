"""
Mission 8 - End-to-End Data Reconciliation.

Reconciles record counts and financial totals across every stage:
  - Raw source row count
  - Clean / accepted row count
  - Rejected / quarantined row count
  - Integrated joined row count (verifies zero join multiplication)
  - Final Parquet read-back row count
  - Total net sales BEFORE integration vs AFTER integration vs Parquet read-back
  - Missing customer/product keys, missing/orphan/multiple payments,
    missing/orphan deliveries, duplicate order-line keys.

Saves detailed reconciliation CSVs and JSON under `output/reconciliation/`.
"""

from __future__ import annotations

import csv
import json
import logging
from typing import Any, Dict, List

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.config import PipelineConfig
from src.data_quality import QualityResult
from src.joins import IntegrationResult

logger = logging.getLogger("quickcart.reconciliation")


def run_reconciliation(
    spark: SparkSession,
    config: PipelineConfig,
    dq_result: QualityResult,
    int_result: IntegrationResult,
    parquet_verification: Dict[str, Any],
) -> Dict[str, Any]:
    """Produce a complete audit-ready reconciliation report across all datasets."""
    logger.info("=== STAGE: DATA RECONCILIATION ===")

    m = dq_result.quality_metrics
    jc = int_result.join_checks

    # Independent check of Parquet integrated_orders total net_sales
    pq_int_path = config.paths.parquet_dir / "integrated_orders"
    pq_int_df = spark.read.parquet(str(pq_int_path))
    pq_net_sales = float(pq_int_df.agg(F.coalesce(F.sum("net_sales"), F.lit(0.0))).first()[0])
    pq_row_count = pq_int_df.count()

    # Duplicate order-line business key count in clean vs rejected
    dup_key_count = dq_result.rejected_orders.filter(
        F.col("rejection_reason") == "DUPLICATE_ORDER_LINE_KEY"
    ).count()
    clean_dup_check = (
        dq_result.clean_orders
        .groupBy("order_id", "product_id")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    stage_checks: List[Dict[str, Any]] = []
    for ds_name in ("orders", "customers", "products", "payments", "deliveries"):
        src = m[ds_name]["total"]
        valid = m[ds_name]["valid"]
        rej = m[ds_name]["rejected"]
        balanced = (src == valid + rej)
        stage_checks.append({
            "dataset": ds_name,
            "source_rows": src,
            "accepted_rows": valid,
            "rejected_rows": rej,
            "accounted_delta": src - (valid + rej),
            "status": "PASS" if balanced else "FAIL",
            "explanation": (
                "All source rows accounted for (accepted + rejected = source)."
                if balanced
                else "Mismatch between source and accepted + rejected counts!"
            ),
        })

    # Add integration & Parquet reconciliation rows
    reconciliation_checks = [
        {
            "check_name": "Orders Raw = Clean + Rejected",
            "expected": m["orders"]["total"],
            "actual": m["orders"]["valid"] + m["orders"]["rejected"],
            "difference": (m["orders"]["valid"] + m["orders"]["rejected"]) - m["orders"]["total"],
            "status": "PASS" if m["orders"]["total"] == m["orders"]["valid"] + m["orders"]["rejected"] else "FAIL",
            "notes": "No raw order row lost during cleansing or deduplication.",
        },
        {
            "check_name": "Duplicate Order-Line Keys in Clean Output",
            "expected": 0,
            "actual": clean_dup_check,
            "difference": clean_dup_check,
            "status": "PASS" if clean_dup_check == 0 else "FAIL",
            "notes": f"{dup_key_count} duplicate (order_id, product_id) rows quarantined to rejected/orders.",
        },
        {
            "check_name": "Joined Order Lines vs Clean Order Lines (No Fan-Out)",
            "expected": jc["pre_join_order_lines"],
            "actual": jc["post_join_order_lines"],
            "difference": jc["row_multiplication_delta"],
            "status": "PASS" if jc["row_multiplication_delta"] == 0 else "FAIL",
            "notes": "Payments & deliveries aggregated to order_id grain before LEFT JOIN.",
        },
        {
            "check_name": "Net Sales Pre-Integration vs Post-Integration",
            "expected": jc["pre_join_net_sales"],
            "actual": jc["post_join_net_sales"],
            "difference": jc["net_sales_diff"],
            "status": "PASS" if abs(jc["net_sales_diff"]) < 0.05 else "FAIL",
            "notes": "Exact revenue preservation across multi-table joins.",
        },
        {
            "check_name": "Integrated Parquet Read-Back Row Count",
            "expected": jc["post_join_order_lines"],
            "actual": pq_row_count,
            "difference": pq_row_count - jc["post_join_order_lines"],
            "status": "PASS" if pq_row_count == jc["post_join_order_lines"] else "FAIL",
            "notes": "Partitioned Parquet read-back matches in-memory integrated DataFrame.",
        },
        {
            "check_name": "Integrated Parquet Read-Back Net Sales",
            "expected": jc["post_join_net_sales"],
            "actual": round(pq_net_sales, 2),
            "difference": round(pq_net_sales - jc["post_join_net_sales"], 2),
            "status": "PASS" if abs(pq_net_sales - jc["post_join_net_sales"]) < 0.05 else "FAIL",
            "notes": "No floating-point or partition loss after Parquet round-trip.",
        },
    ]

    # Exception / unmatched summary table
    exception_summary = [
        {"metric": "unique_clean_orders", "count": jc["unique_clean_orders"], "treatment": "Order-level denominator for payment/delivery reconciliation."},
        {"metric": "duplicate_order_line_keys_quarantined", "count": dup_key_count, "treatment": "First row kept; duplicates routed to data/processed/rejected/orders."},
        {"metric": "order_lines_missing_customer_master", "count": jc["missing_customer_lines"], "treatment": "Retained via LEFT JOIN with customer_matched_flag=false."},
        {"metric": "order_lines_missing_product_master", "count": jc["missing_product_lines"], "treatment": "Retained via LEFT JOIN with category_filled='Unknown Product'."},
        {"metric": "orders_missing_payment_record", "count": jc["missing_payment_orders"], "treatment": "Flagged MISSING_PAYMENT in payment_reconciliation report."},
        {"metric": "orphan_payment_orders_no_order", "count": jc["unmatched_orphan_payment_orders"], "treatment": "Captured via FULL OUTER JOIN as ORPHAN_PAYMENT_NO_ORDER."},
        {"metric": "orders_with_multiple_payments", "count": jc["multi_payment_orders"], "treatment": "Aggregated to 1 row per order_id (retry/split tracked) — prevents revenue inflation."},
        {"metric": "orders_missing_delivery_record", "count": jc["missing_delivery_orders"], "treatment": "Flagged MISSING_DELIVERY in delivery_reconciliation report."},
        {"metric": "orphan_delivery_orders_no_order", "count": jc["unmatched_orphan_delivery_orders"], "treatment": "Captured via FULL OUTER JOIN as ORPHAN_DELIVERY_NO_ORDER."},
        {"metric": "products_with_unexpected_category", "count": m["products"]["unexpected_categories"], "treatment": "Standardised to 'Uncategorised'; raw_category preserved & logged in DQ report."},
    ]

    # Payment & delivery reconciliation status breakdowns
    pay_recon_breakdown = [
        r.asDict()
        for r in int_result.payment_reconciliation
        .groupBy("reconciliation_status")
        .agg(F.count("*").alias("order_count"))
        .orderBy(F.col("order_count").desc())
        .collect()
    ]
    del_recon_breakdown = [
        r.asDict()
        for r in int_result.delivery_reconciliation
        .groupBy("reconciliation_status")
        .agg(F.count("*").alias("order_count"))
        .orderBy(F.col("order_count").desc())
        .collect()
    ]

    report = {
        "stage_counts": stage_checks,
        "reconciliation_checks": reconciliation_checks,
        "exception_summary": exception_summary,
        "payment_reconciliation_breakdown": pay_recon_breakdown,
        "delivery_reconciliation_breakdown": del_recon_breakdown,
        "all_checks_passed": all(c["status"] == "PASS" for c in reconciliation_checks)
        and all(s["status"] == "PASS" for s in stage_checks),
    }

    # Save CSV & JSON outputs
    recon_dir = config.paths.reconciliation_dir
    recon_dir.mkdir(parents=True, exist_ok=True)
    (recon_dir / "reconciliation_report.json").write_text(json.dumps(report, indent=2), encoding="utf-8")

    with (recon_dir / "reconciliation_stage_counts.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(stage_checks[0].keys()))
        w.writeheader()
        w.writerows(stage_checks)

    with (recon_dir / "reconciliation_checks.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(reconciliation_checks[0].keys()))
        w.writeheader()
        w.writerows(reconciliation_checks)

    with (recon_dir / "reconciliation_exceptions.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["metric", "count", "treatment"])
        w.writeheader()
        w.writerows(exception_summary)

    with (recon_dir / "payment_reconciliation_status.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["reconciliation_status", "order_count"])
        w.writeheader()
        w.writerows(pay_recon_breakdown)

    with (recon_dir / "delivery_reconciliation_status.csv").open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["reconciliation_status", "order_count"])
        w.writeheader()
        w.writerows(del_recon_breakdown)

    logger.info("Reconciliation complete | all_checks_passed=%s", report["all_checks_passed"])
    for c in reconciliation_checks:
        logger.info("  [%s] %s | expected=%s | actual=%s", c["status"], c["check_name"], c["expected"], c["actual"])

    return report
