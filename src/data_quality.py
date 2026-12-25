"""
Mission 2 - Data Quality Assessment, Cleansing, and Quarantine.

Applies every PDF data rule using scalable PySpark DataFrame operations
(Spark 4.x ANSI-safe via `try_cast` and `try_to_date`):
  1. Required business keys must be present (non-null, non-blank).
  2. Quantity must be a positive integer (> 0).
  3. Unit price must be greater than zero (> 0).
  4. Discount must be between 0 and gross_amount (quantity * unit_price).
  5. Dates are parsed into DateType across supported formats; malformed values quarantined.
  6. Duplicate transaction rows detected using documented business key (order_id, product_id)
     and routed to rejected output — never silently dropped.
  7. Missing/unmatched payments & deliveries preserved for reconciliation.
  8. Unexpected product categories & delivery anomalies (delivery_date < dispatch_date)
     captured in the quality issue register without corrupting revenue metrics.

Outputs:
  - Clean DataFrames (valid records, standardised columns, strict types)
  - Rejected DataFrames (with rejection_reason, source_dataset, issue_category)
  - Consolidated data-quality summary CSV & JSON
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from typing import Any, Dict, List

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src.config import PipelineConfig

logger = logging.getLogger("quickcart.data_quality")


@dataclass
class QualityResult:
    """Container holding clean, rejected, and reporting DataFrames."""

    clean_orders: DataFrame
    rejected_orders: DataFrame
    clean_customers: DataFrame
    rejected_customers: DataFrame
    clean_products: DataFrame
    rejected_products: DataFrame
    clean_payments: DataFrame
    rejected_payments: DataFrame
    clean_deliveries: DataFrame
    rejected_deliveries: DataFrame
    quality_summary_df: DataFrame
    quality_metrics: Dict[str, Any]


def _parse_multi_date(col_name: str, formats: List[str]) -> Column:
    """
    Parse a string date column across multiple formats safely (ANSI-compliant).
    Returns NULL if the input matches none of the valid calendar formats.
    """
    trimmed = F.trim(F.col(col_name))
    candidates = [F.expr(f"try_to_date(trim(`{col_name}`), '{fmt}')") for fmt in formats]
    return F.when(trimmed.isNull() | (trimmed == ""), F.lit(None).cast("date")).otherwise(
        F.coalesce(*candidates)
    )


def _is_blank(col_name: str) -> Column:
    return F.col(col_name).isNull() | (F.trim(F.col(col_name)) == "")


def clean_orders(raw_orders: DataFrame, config: PipelineConfig) -> tuple[DataFrame, DataFrame]:
    """
    Validate, type-cast, deduplicate, and split orders into clean & rejected DataFrames.

    Documented business key for duplicate detection: (order_id, product_id)
    (Each order line represents a distinct product within an order.)
    """
    valid_channels = config.rules.valid_channels
    df = (
        raw_orders
        .withColumn("order_id_clean", F.upper(F.trim(F.col("order_id"))))
        .withColumn("customer_id_clean", F.upper(F.trim(F.col("customer_id"))))
        .withColumn("product_id_clean", F.upper(F.trim(F.col("product_id"))))
        .withColumn("channel_clean", F.trim(F.col("channel")))
        .withColumn("city_clean", F.initcap(F.trim(F.col("city"))))
        .withColumn("order_date_parsed", _parse_multi_date("order_date", config.rules.date_formats))
        # Strict integer check for quantity (rejects floats like "1.5" or text like "two")
        .withColumn(
            "quantity_parsed",
            F.when(
                F.trim(F.col("quantity")).rlike(r"^-?\d+$"),
                F.expr("try_cast(trim(quantity) as int)"),
            ).otherwise(F.lit(None).cast("int")),
        )
        .withColumn("unit_price_parsed", F.expr("try_cast(trim(unit_price) as double)"))
        .withColumn("discount_parsed", F.expr("try_cast(trim(discount) as double)"))
        .withColumn(
            "gross_line_check",
            F.col("quantity_parsed").cast("double") * F.col("unit_price_parsed"),
        )
    )

    # First evaluate structural / rule-level validity per row
    rejection_reason = (
        F.when(F.col("_corrupt_record").isNotNull(), F.lit("CORRUPT_CSV_RECORD"))
        .when(_is_blank("order_id"), F.lit("MISSING_ORDER_ID"))
        .when(_is_blank("customer_id"), F.lit("MISSING_CUSTOMER_ID"))
        .when(_is_blank("product_id"), F.lit("MISSING_PRODUCT_ID"))
        .when(F.col("order_date_parsed").isNull(), F.lit("MALFORMED_ORDER_DATE"))
        .when(F.col("quantity_parsed").isNull(), F.lit("INVALID_QUANTITY_TYPE"))
        .when(F.col("quantity_parsed") <= 0, F.lit("NON_POSITIVE_QUANTITY"))
        .when(F.col("unit_price_parsed").isNull(), F.lit("INVALID_UNIT_PRICE_TYPE"))
        .when(F.col("unit_price_parsed") <= 0, F.lit("NON_POSITIVE_UNIT_PRICE"))
        .when(F.col("discount_parsed").isNull(), F.lit("INVALID_DISCOUNT_TYPE"))
        .when(F.col("discount_parsed") < 0, F.lit("NEGATIVE_DISCOUNT"))
        .when(F.col("discount_parsed") > F.col("gross_line_check") + F.lit(0.01), F.lit("DISCOUNT_EXCEEDS_GROSS"))
        .when(~F.col("channel_clean").isin(valid_channels), F.lit("INVALID_CHANNEL"))
        .otherwise(F.lit(None).cast("string"))
    )

    df = df.withColumn("rule_rejection", rejection_reason)

    # Categorise issue type for reporting
    issue_category_expr = (
        F.when(F.col("rule_rejection").isin("CORRUPT_CSV_RECORD"), F.lit("CORRUPT_RECORD"))
        .when(F.col("rule_rejection").isin("MISSING_ORDER_ID", "MISSING_CUSTOMER_ID", "MISSING_PRODUCT_ID"), F.lit("NULL_BUSINESS_KEY"))
        .when(F.col("rule_rejection").isin("MALFORMED_ORDER_DATE"), F.lit("MALFORMED_DATE"))
        .when(
            F.col("rule_rejection").isin(
                "INVALID_QUANTITY_TYPE", "NON_POSITIVE_QUANTITY",
                "INVALID_UNIT_PRICE_TYPE", "NON_POSITIVE_UNIT_PRICE",
                "INVALID_DISCOUNT_TYPE", "NEGATIVE_DISCOUNT", "DISCOUNT_EXCEEDS_GROSS",
            ),
            F.lit("INVALID_NUMERIC"),
        )
        .when(F.col("rule_rejection") == "INVALID_CHANNEL", F.lit("UNEXPECTED_CATEGORY"))
        .otherwise(F.lit("VALID"))
    )
    df = df.withColumn("rule_category", issue_category_expr)

    # Split rule-failed rows from candidate valid rows
    rule_failed = (
        df.filter(F.col("rule_rejection").isNotNull())
        .select(
            F.col("order_id"),
            F.col("order_date"),
            F.col("customer_id"),
            F.col("product_id"),
            F.col("quantity"),
            F.col("unit_price"),
            F.col("discount"),
            F.col("channel"),
            F.col("city"),
            F.lit("orders").alias("source_dataset"),
            F.col("rule_category").alias("issue_category"),
            F.col("rule_rejection").alias("rejection_reason"),
        )
    )

    # Detect duplicate order-line business keys (order_id, product_id) among valid candidates
    candidates = df.filter(F.col("rule_rejection").isNull())
    dedup_window = Window.partitionBy("order_id_clean", "product_id_clean").orderBy(
        F.col("order_date_parsed").asc(),
        F.col("customer_id_clean").asc(),
        F.col("quantity_parsed").desc(),
        F.col("unit_price_parsed").desc(),
    )
    ranked = candidates.withColumn("_rn", F.row_number().over(dedup_window))

    duplicates = (
        ranked.filter(F.col("_rn") > 1)
        .select(
            F.col("order_id"),
            F.col("order_date"),
            F.col("customer_id"),
            F.col("product_id"),
            F.col("quantity"),
            F.col("unit_price"),
            F.col("discount"),
            F.col("channel"),
            F.col("city"),
            F.lit("orders").alias("source_dataset"),
            F.lit("DUPLICATE_KEY").alias("issue_category"),
            F.lit("DUPLICATE_ORDER_LINE_KEY").alias("rejection_reason"),
        )
    )

    clean = (
        ranked.filter(F.col("_rn") == 1)
        .select(
            F.col("order_id_clean").alias("order_id"),
            F.col("order_date_parsed").alias("order_date"),
            F.col("customer_id_clean").alias("customer_id"),
            F.col("product_id_clean").alias("product_id"),
            F.col("quantity_parsed").alias("quantity"),
            F.round(F.col("unit_price_parsed"), 2).alias("unit_price"),
            F.round(F.col("discount_parsed"), 2).alias("discount"),
            F.col("channel_clean").alias("channel"),
            F.col("city_clean").alias("city"),
            F.date_format(F.col("order_date_parsed"), "yyyy-MM").alias("order_month"),
        )
    )

    rejected = rule_failed.unionByName(duplicates)
    return clean, rejected


def clean_customers(raw_customers: DataFrame, config: PipelineConfig) -> tuple[DataFrame, DataFrame, DataFrame]:
    """
    Validate customers master data.
    Quarantines null/duplicate customer_id; flags malformed registration dates or
    blank emails in quality_issues while retaining valid customer master records.
    """
    df = (
        raw_customers
        .withColumn("customer_id_clean", F.upper(F.trim(F.col("customer_id"))))
        .withColumn("customer_name_clean", F.trim(F.col("customer_name")))
        .withColumn("email_clean", F.lower(F.trim(F.col("email"))))
        .withColumn("city_clean", F.initcap(F.trim(F.col("city"))))
        .withColumn("segment_clean", F.trim(F.col("customer_segment")))
        .withColumn("reg_date_parsed", _parse_multi_date("registration_date", config.rules.date_formats))
    )

    reason = (
        F.when(F.col("_corrupt_record").isNotNull(), F.lit("CORRUPT_CSV_RECORD"))
        .when(_is_blank("customer_id"), F.lit("MISSING_CUSTOMER_ID"))
        .otherwise(F.lit(None).cast("string"))
    )
    df = df.withColumn("rule_rejection", reason)

    rule_failed = (
        df.filter(F.col("rule_rejection").isNotNull())
        .select(
            F.col("customer_id").alias("record_key"),
            F.lit("customers").alias("source_dataset"),
            F.lit("NULL_BUSINESS_KEY").alias("issue_category"),
            F.col("rule_rejection").alias("rejection_reason"),
        )
    )

    w = Window.partitionBy("customer_id_clean").orderBy(F.col("reg_date_parsed").asc_nulls_last())
    ranked = df.filter(F.col("rule_rejection").isNull()).withColumn("_rn", F.row_number().over(w))

    dups = (
        ranked.filter(F.col("_rn") > 1)
        .select(
            F.col("customer_id").alias("record_key"),
            F.lit("customers").alias("source_dataset"),
            F.lit("DUPLICATE_KEY").alias("issue_category"),
            F.lit("DUPLICATE_CUSTOMER_ID").alias("rejection_reason"),
        )
    )

    valid_base = ranked.filter(F.col("_rn") == 1)

    # Non-blocking attribute issues (logged for governance without breaking order joins)
    attr_issues = (
        valid_base.filter(_is_blank("email"))
        .select(
            F.col("customer_id_clean").alias("record_key"),
            F.lit("customers").alias("source_dataset"),
            F.lit("NULL_ATTRIBUTE").alias("issue_category"),
            F.lit("MISSING_EMAIL").alias("rejection_reason"),
        )
        .unionByName(
            valid_base.filter(F.col("reg_date_parsed").isNull())
            .select(
                F.col("customer_id_clean").alias("record_key"),
                F.lit("customers").alias("source_dataset"),
                F.lit("MALFORMED_DATE").alias("issue_category"),
                F.lit("MALFORMED_REGISTRATION_DATE").alias("rejection_reason"),
            )
        )
    )

    clean = valid_base.select(
        F.col("customer_id_clean").alias("customer_id"),
        F.col("customer_name_clean").alias("customer_name"),
        F.when(_is_blank("email"), F.lit("UNKNOWN")).otherwise(F.col("email_clean")).alias("email"),
        F.col("city_clean").alias("city"),
        F.col("segment_clean").alias("customer_segment"),
        F.col("reg_date_parsed").alias("registration_date"),
    )

    rejected = rule_failed.unionByName(dups)
    return clean, rejected, attr_issues


def clean_products(raw_products: DataFrame, config: PipelineConfig) -> tuple[DataFrame, DataFrame, DataFrame]:
    """
    Validate products master data.
    Detects unexpected categories (standardises known whitespace/casing issues
    and logs unknown ones) and negative/invalid list prices.
    """
    valid_cats = config.rules.valid_categories
    df = (
        raw_products
        .withColumn("product_id_clean", F.upper(F.trim(F.col("product_id"))))
        .withColumn("product_name_clean", F.trim(F.col("product_name")))
        .withColumn("category_trimmed", F.trim(F.col("category")))
        .withColumn("brand_clean", F.trim(F.col("brand")))
        .withColumn("list_price_parsed", F.expr("try_cast(trim(list_price) as double)"))
        .withColumn("active_flag_clean", F.upper(F.trim(F.col("active_flag"))))
        .withColumn(
            "is_unexpected_category",
            F.when(~F.col("category_trimmed").isin(valid_cats), F.lit(True)).otherwise(F.lit(False)),
        )
    )

    # Identify key / structural failures
    reason = (
        F.when(F.col("_corrupt_record").isNotNull(), F.lit("CORRUPT_CSV_RECORD"))
        .when(_is_blank("product_id"), F.lit("MISSING_PRODUCT_ID"))
        .otherwise(F.lit(None).cast("string"))
    )
    df = df.withColumn("rule_rejection", reason)

    rule_failed = (
        df.filter(F.col("rule_rejection").isNotNull())
        .select(
            F.col("product_id").alias("record_key"),
            F.lit("products").alias("source_dataset"),
            F.lit("NULL_BUSINESS_KEY").alias("issue_category"),
            F.col("rule_rejection").alias("rejection_reason"),
        )
    )

    w = Window.partitionBy("product_id_clean").orderBy(F.col("active_flag_clean").desc())
    ranked = df.filter(F.col("rule_rejection").isNull()).withColumn("_rn", F.row_number().over(w))

    dups = (
        ranked.filter(F.col("_rn") > 1)
        .select(
            F.col("product_id").alias("record_key"),
            F.lit("products").alias("source_dataset"),
            F.lit("DUPLICATE_KEY").alias("issue_category"),
            F.lit("DUPLICATE_PRODUCT_ID").alias("rejection_reason"),
        )
    )

    valid_base = ranked.filter(F.col("_rn") == 1)

    # Track unexpected categories & negative list prices as quality issues
    cat_issues = (
        valid_base.filter(F.col("is_unexpected_category"))
        .select(
            F.col("product_id_clean").alias("record_key"),
            F.lit("products").alias("source_dataset"),
            F.lit("UNEXPECTED_CATEGORY").alias("issue_category"),
            F.concat(F.lit("UNEXPECTED_CATEGORY:"), F.coalesce(F.col("category"), F.lit("NULL"))).alias("rejection_reason"),
        )
    )
    price_issues = (
        valid_base.filter(F.col("list_price_parsed").isNull() | (F.col("list_price_parsed") <= 0))
        .select(
            F.col("product_id_clean").alias("record_key"),
            F.lit("products").alias("source_dataset"),
            F.lit("INVALID_NUMERIC").alias("issue_category"),
            F.lit("NON_POSITIVE_LIST_PRICE").alias("rejection_reason"),
        )
    )

    # Standardise unexpected category labels to 'Uncategorised' in curated dimension
    # while keeping original value in `raw_category` for complete auditability
    clean = valid_base.select(
        F.col("product_id_clean").alias("product_id"),
        F.col("product_name_clean").alias("product_name"),
        F.when(F.col("is_unexpected_category"), F.lit("Uncategorised"))
        .otherwise(F.col("category_trimmed"))
        .alias("category"),
        F.col("category").alias("raw_category"),
        F.col("is_unexpected_category").alias("unexpected_category_flag"),
        F.col("brand_clean").alias("brand"),
        F.when(F.col("list_price_parsed") > 0, F.round(F.col("list_price_parsed"), 2))
        .otherwise(F.lit(None).cast("double"))
        .alias("list_price"),
        F.when(F.col("active_flag_clean").isin("Y", "N"), F.col("active_flag_clean"))
        .otherwise(F.lit("U"))
        .alias("active_flag"),
    )

    rejected = rule_failed.unionByName(dups)
    attr_issues = cat_issues.unionByName(price_issues)
    return clean, rejected, attr_issues


def clean_payments(raw_payments: DataFrame, config: PipelineConfig) -> tuple[DataFrame, DataFrame]:
    """Validate payment records while preserving unmatched order_ids for reconciliation."""
    df = (
        raw_payments
        .withColumn("payment_id_clean", F.upper(F.trim(F.col("payment_id"))))
        .withColumn("order_id_clean", F.upper(F.trim(F.col("order_id"))))
        .withColumn("payment_date_parsed", _parse_multi_date("payment_date", config.rules.date_formats))
        .withColumn("payment_method_clean", F.trim(F.col("payment_method")))
        .withColumn("payment_amount_parsed", F.expr("try_cast(trim(payment_amount) as double)"))
        .withColumn("payment_status_clean", F.upper(F.trim(F.col("payment_status"))))
    )

    reason = (
        F.when(F.col("_corrupt_record").isNotNull(), F.lit("CORRUPT_CSV_RECORD"))
        .when(_is_blank("payment_id"), F.lit("MISSING_PAYMENT_ID"))
        .when(_is_blank("order_id"), F.lit("MISSING_ORDER_ID"))
        .when(F.col("payment_date_parsed").isNull(), F.lit("MALFORMED_PAYMENT_DATE"))
        .when(F.col("payment_amount_parsed").isNull(), F.lit("INVALID_PAYMENT_AMOUNT_TYPE"))
        .when(F.col("payment_amount_parsed") <= 0, F.lit("NON_POSITIVE_PAYMENT_AMOUNT"))
        .when(~F.col("payment_status_clean").isin(config.rules.valid_payment_statuses), F.lit("INVALID_PAYMENT_STATUS"))
        .otherwise(F.lit(None).cast("string"))
    )
    issue_cat = (
        F.when(F.col("rule_rejection").isin("MISSING_PAYMENT_ID", "MISSING_ORDER_ID"), F.lit("NULL_BUSINESS_KEY"))
        .when(F.col("rule_rejection") == "MALFORMED_PAYMENT_DATE", F.lit("MALFORMED_DATE"))
        .when(F.col("rule_rejection").isin("INVALID_PAYMENT_AMOUNT_TYPE", "NON_POSITIVE_PAYMENT_AMOUNT"), F.lit("INVALID_NUMERIC"))
        .when(F.col("rule_rejection") == "INVALID_PAYMENT_STATUS", F.lit("UNEXPECTED_CATEGORY"))
        .otherwise(F.lit("CORRUPT_RECORD"))
    )
    df = df.withColumn("rule_rejection", reason).withColumn("rule_category", issue_cat)

    rule_failed = (
        df.filter(F.col("rule_rejection").isNotNull())
        .select(
            F.col("payment_id"), F.col("order_id"), F.col("payment_date"),
            F.col("payment_method"), F.col("payment_amount"), F.col("payment_status"),
            F.lit("payments").alias("source_dataset"),
            F.col("rule_category").alias("issue_category"),
            F.col("rule_rejection").alias("rejection_reason"),
        )
    )

    w = Window.partitionBy("payment_id_clean").orderBy(F.col("payment_date_parsed").desc())
    ranked = df.filter(F.col("rule_rejection").isNull()).withColumn("_rn", F.row_number().over(w))

    dups = (
        ranked.filter(F.col("_rn") > 1)
        .select(
            F.col("payment_id"), F.col("order_id"), F.col("payment_date"),
            F.col("payment_method"), F.col("payment_amount"), F.col("payment_status"),
            F.lit("payments").alias("source_dataset"),
            F.lit("DUPLICATE_KEY").alias("issue_category"),
            F.lit("DUPLICATE_PAYMENT_ID").alias("rejection_reason"),
        )
    )

    clean = ranked.filter(F.col("_rn") == 1).select(
        F.col("payment_id_clean").alias("payment_id"),
        F.col("order_id_clean").alias("order_id"),
        F.col("payment_date_parsed").alias("payment_date"),
        F.col("payment_method_clean").alias("payment_method"),
        F.round(F.col("payment_amount_parsed"), 2).alias("payment_amount"),
        F.col("payment_status_clean").alias("payment_status"),
    )

    return clean, rule_failed.unionByName(dups)


def clean_deliveries(raw_deliveries: DataFrame, config: PipelineConfig) -> tuple[DataFrame, DataFrame]:
    """
    Validate delivery records.
    Quarantines missing keys, invalid dispatch dates, and anomalous
    delivery_date < dispatch_date records while allowing blank delivery_date
    for in-flight statuses (IN_TRANSIT, DISPATCHED, OUT_FOR_DELIVERY, CANCELLED).
    """
    df = (
        raw_deliveries
        .withColumn("delivery_id_clean", F.upper(F.trim(F.col("delivery_id"))))
        .withColumn("order_id_clean", F.upper(F.trim(F.col("order_id"))))
        .withColumn("dispatch_date_parsed", _parse_multi_date("dispatch_date", config.rules.date_formats))
        .withColumn("delivery_date_parsed", _parse_multi_date("delivery_date", config.rules.date_formats))
        .withColumn("delivery_status_clean", F.upper(F.trim(F.col("delivery_status"))))
        .withColumn("courier_partner_clean", F.trim(F.col("courier_partner")))
    )

    reason = (
        F.when(F.col("_corrupt_record").isNotNull(), F.lit("CORRUPT_CSV_RECORD"))
        .when(_is_blank("delivery_id"), F.lit("MISSING_DELIVERY_ID"))
        .when(_is_blank("order_id"), F.lit("MISSING_ORDER_ID"))
        .when(F.col("dispatch_date_parsed").isNull(), F.lit("MALFORMED_DISPATCH_DATE"))
        .when(
            (~_is_blank("delivery_date")) & F.col("delivery_date_parsed").isNull(),
            F.lit("MALFORMED_DELIVERY_DATE"),
        )
        .when(
            F.col("delivery_date_parsed").isNotNull()
            & (F.col("delivery_date_parsed") < F.col("dispatch_date_parsed")),
            F.lit("DELIVERY_BEFORE_DISPATCH"),
        )
        .when(~F.col("delivery_status_clean").isin(config.rules.valid_delivery_statuses), F.lit("INVALID_DELIVERY_STATUS"))
        .otherwise(F.lit(None).cast("string"))
    )
    issue_cat = (
        F.when(F.col("rule_rejection").isin("MISSING_DELIVERY_ID", "MISSING_ORDER_ID"), F.lit("NULL_BUSINESS_KEY"))
        .when(F.col("rule_rejection").isin("MALFORMED_DISPATCH_DATE", "MALFORMED_DELIVERY_DATE", "DELIVERY_BEFORE_DISPATCH"), F.lit("MALFORMED_DATE"))
        .when(F.col("rule_rejection") == "INVALID_DELIVERY_STATUS", F.lit("UNEXPECTED_CATEGORY"))
        .otherwise(F.lit("CORRUPT_RECORD"))
    )
    df = df.withColumn("rule_rejection", reason).withColumn("rule_category", issue_cat)

    rule_failed = (
        df.filter(F.col("rule_rejection").isNotNull())
        .select(
            F.col("delivery_id"), F.col("order_id"), F.col("dispatch_date"),
            F.col("delivery_date"), F.col("delivery_status"), F.col("courier_partner"),
            F.lit("deliveries").alias("source_dataset"),
            F.col("rule_category").alias("issue_category"),
            F.col("rule_rejection").alias("rejection_reason"),
        )
    )

    w = Window.partitionBy("delivery_id_clean").orderBy(F.col("dispatch_date_parsed").desc())
    ranked = df.filter(F.col("rule_rejection").isNull()).withColumn("_rn", F.row_number().over(w))

    dups = (
        ranked.filter(F.col("_rn") > 1)
        .select(
            F.col("delivery_id"), F.col("order_id"), F.col("dispatch_date"),
            F.col("delivery_date"), F.col("delivery_status"), F.col("courier_partner"),
            F.lit("deliveries").alias("source_dataset"),
            F.lit("DUPLICATE_KEY").alias("issue_category"),
            F.lit("DUPLICATE_DELIVERY_ID").alias("rejection_reason"),
        )
    )

    clean = ranked.filter(F.col("_rn") == 1).select(
        F.col("delivery_id_clean").alias("delivery_id"),
        F.col("order_id_clean").alias("order_id"),
        F.col("dispatch_date_parsed").alias("dispatch_date"),
        F.col("delivery_date_parsed").alias("delivery_date"),
        F.col("delivery_status_clean").alias("delivery_status"),
        F.col("courier_partner_clean").alias("courier_partner"),
    )

    return clean, rule_failed.unionByName(dups)


def run_data_quality(
    spark: SparkSession,
    raw_dfs: Dict[str, DataFrame],
    config: PipelineConfig,
) -> QualityResult:
    """Execute data-quality validation across all five datasets and build report."""
    logger.info("=== STAGE: DATA QUALITY & CLEANSING ===")

    c_orders, r_orders = clean_orders(raw_dfs["orders"], config)
    c_customers, r_customers, i_customers = clean_customers(raw_dfs["customers"], config)
    c_products, r_products, i_products = clean_products(raw_dfs["products"], config)
    c_payments, r_payments = clean_payments(raw_dfs["payments"], config)
    c_deliveries, r_deliveries = clean_deliveries(raw_dfs["deliveries"], config)

    # Combine every rejected / issue record into a unified summary view
    unified_issues = (
        r_orders.select(
            F.col("order_id").alias("record_key"),
            "source_dataset", "issue_category", "rejection_reason",
        )
        .unionByName(r_customers)
        .unionByName(i_customers)
        .unionByName(r_products)
        .unionByName(i_products)
        .unionByName(
            r_payments.select(
                F.col("payment_id").alias("record_key"),
                "source_dataset", "issue_category", "rejection_reason",
            )
        )
        .unionByName(
            r_deliveries.select(
                F.col("delivery_id").alias("record_key"),
                "source_dataset", "issue_category", "rejection_reason",
            )
        )
    )

    quality_summary_df = (
        unified_issues
        .groupBy("source_dataset", "issue_category", "rejection_reason")
        .agg(F.count("*").alias("issue_count"))
        .orderBy("source_dataset", F.col("issue_count").desc())
    )

    # Gather exact summary metrics for reporting & reconciliation
    metrics: Dict[str, Any] = {
        "orders": {
            "total": raw_dfs["orders"].count(),
            "valid": c_orders.count(),
            "rejected": r_orders.count(),
        },
        "customers": {
            "total": raw_dfs["customers"].count(),
            "valid": c_customers.count(),
            "rejected": r_customers.count(),
            "attribute_issues": i_customers.count(),
        },
        "products": {
            "total": raw_dfs["products"].count(),
            "valid": c_products.count(),
            "rejected": r_products.count(),
            "attribute_issues": i_products.count(),
            "unexpected_categories": c_products.filter(F.col("unexpected_category_flag")).count(),
        },
        "payments": {
            "total": raw_dfs["payments"].count(),
            "valid": c_payments.count(),
            "rejected": r_payments.count(),
        },
        "deliveries": {
            "total": raw_dfs["deliveries"].count(),
            "valid": c_deliveries.count(),
            "rejected": r_deliveries.count(),
        },
    }

    # Category roll-up for orders specifically (matches PDF requirement breakdown)
    order_issue_cats = {
        r["issue_category"]: int(r["cnt"])
        for r in r_orders.groupBy("issue_category").agg(F.count("*").alias("cnt")).collect()
    }
    metrics["orders_rejected_by_category"] = order_issue_cats

    # Save reports
    config.paths.ensure_dirs()
    summary_rows = [r.asDict() for r in quality_summary_df.collect()]
    metrics["issue_breakdown"] = summary_rows

    (config.paths.quality_reports_dir / "quality_metrics.json").write_text(
        json.dumps(metrics, indent=2), encoding="utf-8"
    )

    import csv
    summary_csv = config.paths.quality_reports_dir / "data_quality_summary.csv"
    with summary_csv.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=["source_dataset", "issue_category", "rejection_reason", "issue_count"])
        writer.writeheader()
        writer.writerows(summary_rows)

    for ds_name in ("orders", "customers", "products", "payments", "deliveries"):
        m = metrics[ds_name]
        logger.info(
            "DQ %-10s | total=%7d | valid=%7d | rejected=%5d",
            ds_name, m["total"], m["valid"], m["rejected"],
        )

    return QualityResult(
        clean_orders=c_orders,
        rejected_orders=r_orders,
        clean_customers=c_customers,
        rejected_customers=r_customers,
        clean_products=c_products,
        rejected_products=r_products,
        clean_payments=c_payments,
        rejected_payments=r_payments,
        clean_deliveries=c_deliveries,
        rejected_deliveries=r_deliveries,
        quality_summary_df=quality_summary_df,
        quality_metrics=metrics,
    )
