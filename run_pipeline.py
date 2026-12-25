"""
Single-command entry point for the QuickCart PySpark Data Engineering Pipeline.

Examples:
    python run_pipeline.py
    python run_pipeline.py --regenerate-raw --num-orders 100000 --batch-id batch_2025_v1
    python run_pipeline.py --skip-perf --skip-extensions
"""

from __future__ import annotations

import argparse
import sys

from src.config import PipelineConfig
from src.pipeline import run_pipeline


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run the end-to-end QuickCart PySpark Data Engineering Pipeline."
    )
    parser.add_argument(
        "--batch-id",
        type=str,
        default="batch_2025_full",
        help="Logical batch identifier recorded in logs and execution summary.",
    )
    parser.add_argument(
        "--num-orders",
        type=int,
        default=100_000,
        help="Minimum base order-line records to generate (default: 100000).",
    )
    parser.add_argument(
        "--num-customers",
        type=int,
        default=12_000,
        help="Number of customers to generate (default: 12000).",
    )
    parser.add_argument(
        "--num-products",
        type=int,
        default=600,
        help="Number of products to generate (default: 600).",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Reproducible random seed for dataset generation (default: 42).",
    )
    parser.add_argument(
        "--regenerate-raw",
        action="store_true",
        help="Force regeneration of raw CSV datasets even if they already exist.",
    )
    parser.add_argument(
        "--skip-perf",
        action="store_true",
        help="Skip performance troubleshooting lab benchmarks.",
    )
    parser.add_argument(
        "--skip-extensions",
        action="store_true",
        help="Skip A1 SCD Type 2 and A2 Incremental Watermark demonstrations.",
    )
    parser.add_argument(
        "--skip-sql",
        action="store_true",
        help="Skip Spark SQL analytics queries.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    cfg = PipelineConfig(
        batch_id=args.batch_id,
        regenerate_raw=args.regenerate_raw,
        run_performance_lab=not args.skip_perf,
        run_extensions=not args.skip_extensions,
        run_sql_analytics=not args.skip_sql,
    )
    cfg.datagen.num_orders = args.num_orders
    cfg.datagen.num_customers = args.num_customers
    cfg.datagen.num_products = args.num_products
    cfg.datagen.seed = args.seed

    summary = run_pipeline(cfg)
    print("\n=== QUICKCART PIPELINE FINAL SUMMARY ===")
    print(f"Status                : {summary['status']}")
    print(f"Batch ID              : {summary['batch_id']}")
    print(f"Spark Version         : {summary.get('spark_version')}")
    print(f"Total Duration (sec)  : {summary.get('total_duration_sec')}")
    print(f"Orders Raw/Clean/Rej  : {summary['data_quality']['orders']}")
    print(f"Net Sales Preserved   : Rs {summary['join_checks']['post_join_net_sales']:,.2f} (diff={summary['join_checks']['net_sales_diff']})")
    print(f"Parquet Verified      : {summary['parquet_verification_all_match']}")
    print(f"Reconciliation Passed : {summary['reconciliation_passed']}")
    return 0 if summary["status"] == "SUCCESS" else 1


if __name__ == "__main__":
    sys.exit(main())
