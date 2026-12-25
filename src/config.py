"""
Centralised configuration for the QuickCart PySpark pipeline.

All paths, dataset generation sizes, business rules, Spark settings,
and runtime flags live here so the pipeline is configurable and repeatable
without hardcoding paths across individual modules.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List


# Project root directory (parent of src/)
PROJECT_ROOT: Path = Path(__file__).resolve().parent.parent


@dataclass
class PathConfig:
    """Filesystem locations for inputs, intermediate zones, outputs, and logs."""

    root: Path = PROJECT_ROOT
    data_dir: Path = PROJECT_ROOT / "data"
    raw_dir: Path = PROJECT_ROOT / "data" / "raw"
    processed_dir: Path = PROJECT_ROOT / "data" / "processed"
    clean_dir: Path = PROJECT_ROOT / "data" / "processed" / "clean"
    rejected_dir: Path = PROJECT_ROOT / "data" / "processed" / "rejected"
    integrated_dir: Path = PROJECT_ROOT / "data" / "processed" / "integrated"

    output_dir: Path = PROJECT_ROOT / "output"
    parquet_dir: Path = PROJECT_ROOT / "output" / "parquet"
    business_reports_dir: Path = PROJECT_ROOT / "output" / "business_reports"
    quality_reports_dir: Path = PROJECT_ROOT / "output" / "quality_reports"
    reconciliation_dir: Path = PROJECT_ROOT / "output" / "reconciliation"
    sql_reports_dir: Path = PROJECT_ROOT / "output" / "sql_reports"
    extensions_dir: Path = PROJECT_ROOT / "output" / "extensions"
    scd2_dir: Path = PROJECT_ROOT / "output" / "extensions" / "scd2_customers"
    incremental_dir: Path = PROJECT_ROOT / "output" / "extensions" / "incremental_state"
    performance_dir: Path = PROJECT_ROOT / "output" / "performance"
    charts_dir: Path = PROJECT_ROOT / "output" / "charts"

    logs_dir: Path = PROJECT_ROOT / "logs"
    reports_dir: Path = PROJECT_ROOT / "reports"
    notebooks_dir: Path = PROJECT_ROOT / "notebooks"

    def ensure_dirs(self) -> None:
        """Create every required project directory if it does not exist."""
        for attr in (
            self.raw_dir,
            self.clean_dir,
            self.rejected_dir,
            self.integrated_dir,
            self.parquet_dir,
            self.business_reports_dir,
            self.quality_reports_dir,
            self.reconciliation_dir,
            self.sql_reports_dir,
            self.scd2_dir,
            self.incremental_dir,
            self.performance_dir,
            self.charts_dir,
            self.logs_dir,
            self.reports_dir,
            self.notebooks_dir,
        ):
            attr.mkdir(parents=True, exist_ok=True)


@dataclass
class DataGenConfig:
    """Configurable sizes and seeds for realistic synthetic dataset generation."""

    seed: int = 42
    num_orders: int = 100_000          # Minimum 100,000 order-line records per PDF
    num_customers: int = 12_000
    num_products: int = 600
    start_date: str = "2025-01-01"
    end_date: str = "2025-12-31"
    skewed_city: str = "Mumbai"        # Intentional skew for T01 investigation
    skewed_city_share: float = 0.42    # ~42% of orders come from Mumbai
    skewed_category: str = "Electronics"
    skewed_category_share: float = 0.36
    # Approximate rates of intentional data-quality defects
    null_customer_rate: float = 0.012
    null_product_rate: float = 0.008
    duplicate_order_rate: float = 0.015
    invalid_qty_rate: float = 0.010
    negative_price_rate: float = 0.007
    invalid_discount_rate: float = 0.010
    malformed_date_rate: float = 0.010
    unmatched_customer_rate: float = 0.008
    unmatched_product_rate: float = 0.006
    missing_payment_rate: float = 0.045
    multi_payment_rate: float = 0.060
    unmatched_payment_rate: float = 0.010
    missing_delivery_rate: float = 0.035
    unexpected_category_count: int = 18


@dataclass
class SparkConfig:
    """SparkSession settings tuned for a local Windows developer workstation."""

    app_name: str = "QuickCart_PySpark_Pipeline"
    master: str = "local[*]"
    driver_memory: str = "4g"
    shuffle_partitions: int = 8
    auto_broadcast_join_threshold: str = "10485760"  # 10 MB
    timezone: str = "UTC"
    enable_ui: bool = True
    log_level: str = "WARN"
    # Preferred Java 21 path on Windows if JAVA_HOME points to a missing JDK
    preferred_java_homes: List[str] = field(
        default_factory=lambda: [
            os.environ.get("JAVA_HOME", ""),
            r"C:\Program Files\Java\jdk-21",
            r"C:\Program Files\Java\jdk-17",
        ]
    )


@dataclass
class BusinessRules:
    """Domain rules and controlled vocabularies enforced during cleansing."""

    valid_channels: List[str] = field(default_factory=lambda: ["Website", "Mobile App"])
    valid_categories: List[str] = field(
        default_factory=lambda: [
            "Electronics",
            "Fashion",
            "Home & Kitchen",
            "Beauty & Personal Care",
            "Grocery & Essentials",
            "Sports & Fitness",
            "Books & Stationery",
            "Toys & Baby",
        ]
    )
    valid_payment_statuses: List[str] = field(
        default_factory=lambda: ["SUCCESS", "FAILED", "PENDING", "REFUNDED"]
    )
    valid_payment_methods: List[str] = field(
        default_factory=lambda: ["UPI", "Credit Card", "Debit Card", "Net Banking", "COD", "Wallet"]
    )
    valid_delivery_statuses: List[str] = field(
        default_factory=lambda: ["DELIVERED", "IN_TRANSIT", "OUT_FOR_DELIVERY", "DISPATCHED", "CANCELLED", "RETURNED"]
    )
    valid_segments: List[str] = field(
        default_factory=lambda: ["Regular", "Prime", "VIP", "New"]
    )
    max_reasonable_qty: int = 100
    date_formats: List[str] = field(
        default_factory=lambda: ["yyyy-MM-dd", "dd-MM-yyyy", "yyyy/MM/dd", "MM/dd/yyyy"]
    )


@dataclass
class PipelineConfig:
    """Top-level configuration object passed through every pipeline stage."""

    batch_id: str = "batch_2025_full"
    paths: PathConfig = field(default_factory=PathConfig)
    datagen: DataGenConfig = field(default_factory=DataGenConfig)
    spark: SparkConfig = field(default_factory=SparkConfig)
    rules: BusinessRules = field(default_factory=BusinessRules)
    regenerate_raw: bool = False
    run_performance_lab: bool = True
    run_extensions: bool = True
    run_sql_analytics: bool = True

    def raw_files(self) -> Dict[str, Path]:
        return {
            "orders": self.paths.raw_dir / "orders.csv",
            "customers": self.paths.raw_dir / "customers.csv",
            "products": self.paths.raw_dir / "products.csv",
            "payments": self.paths.raw_dir / "payments.csv",
            "deliveries": self.paths.raw_dir / "deliveries.csv",
        }
