"""
Mission 3 - Multi-Source Data Integration.

Integrates all five cleansed QuickCart datasets:
  - orders (order-line fact grain)
  - customers (master dimension — broadcast left join)
  - products (master dimension — broadcast left join)
  - payments (aggregated to order-level grain BEFORE left join!)
  - deliveries (aggregated to order-level grain BEFORE left join!)

Why aggregate payments and deliveries first?
  A single order can have multiple payment attempts (e.g., FAILED -> SUCCESS)
  or multiple delivery attempts (e.g., RETURNED -> DELIVERED). Joining raw
  order lines directly to raw payments/deliveries creates a many-to-many /
  one-to-many fan-out that MULTIPLIES rows and INFLATES net_sales.
  By pre-aggregating payments and deliveries to 1 row per order_id, every
  left join preserves the exact order-line row count and net_sales total.

Also produces full-outer reconciliation DataFrames and unmatched exception
reports so no missing or orphan record is ever hidden.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Dict

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

logger = logging.getLogger("quickcart.joins")


@dataclass
class IntegrationResult:
    """Container holding the integrated fact table and exception reports."""

    integrated_orders: DataFrame
    payment_order_summary: DataFrame
    delivery_order_summary: DataFrame
    payment_reconciliation: DataFrame
    delivery_reconciliation: DataFrame
    missing_customers: DataFrame
    missing_products: DataFrame
    missing_payments: DataFrame
    unmatched_payments: DataFrame
    missing_deliveries: DataFrame
    unmatched_deliveries: DataFrame
    multi_payment_orders: DataFrame
    join_checks: Dict[str, object]


def aggregate_payments_to_order_grain(clean_payments: DataFrame) -> DataFrame:
    """
    Collapse payments from payment-level grain to 1 row per order_id.

    Determines the latest payment record deterministically via row_number()
    while retaining aggregate totals and retry counts across all attempts.
    """
    latest_w = Window.partitionBy("order_id").orderBy(
        F.col("payment_date").desc(),
        F.when(F.col("payment_status") == "SUCCESS", 1)
        .when(F.col("payment_status") == "REFUNDED", 2)
        .when(F.col("payment_status") == "PENDING", 3)
        .otherwise(4).asc(),
        F.col("payment_id").desc(),
    )
    latest_payment = (
        clean_payments
        .withColumn("_rn", F.row_number().over(latest_w))
        .filter(F.col("_rn") == 1)
        .select(
            "order_id",
            F.col("payment_id").alias("latest_payment_id"),
            F.col("payment_date").alias("latest_payment_date"),
            F.col("payment_method").alias("primary_payment_method"),
            F.col("payment_status").alias("latest_payment_status"),
        )
    )

    agg_payment = (
        clean_payments
        .groupBy("order_id")
        .agg(
            F.count("*").alias("payment_count"),
            F.sum(F.when(F.col("payment_status") == "SUCCESS", 1).otherwise(0)).alias("success_payment_count"),
            F.sum(F.when(F.col("payment_status") == "FAILED", 1).otherwise(0)).alias("failed_payment_count"),
            F.sum(F.when(F.col("payment_status") == "PENDING", 1).otherwise(0)).alias("pending_payment_count"),
            F.sum(F.when(F.col("payment_status") == "REFUNDED", 1).otherwise(0)).alias("refunded_payment_count"),
            F.round(F.sum("payment_amount"), 2).alias("total_payment_amount_all_attempts"),
            F.round(
                F.sum(F.when(F.col("payment_status") == "SUCCESS", F.col("payment_amount")).otherwise(0.0)),
                2,
            ).alias("successful_payment_amount"),
        )
        .withColumn("has_multiple_payments", F.col("payment_count") > 1)
    )

    return agg_payment.join(latest_payment, on="order_id", how="inner")


def aggregate_deliveries_to_order_grain(clean_deliveries: DataFrame) -> DataFrame:
    """
    Collapse deliveries from delivery-attempt grain to 1 row per order_id.

    Retains the latest delivery status, courier partner, attempt count, and
    delivery_duration_days (datediff between delivery_date and dispatch_date).
    """
    latest_w = Window.partitionBy("order_id").orderBy(
        F.col("dispatch_date").desc(),
        F.col("delivery_date").desc_nulls_last(),
        F.col("delivery_id").desc(),
    )
    latest_delivery = (
        clean_deliveries
        .withColumn("_rn", F.row_number().over(latest_w))
        .filter(F.col("_rn") == 1)
        .select(
            "order_id",
            F.col("delivery_id").alias("latest_delivery_id"),
            F.col("dispatch_date").alias("latest_dispatch_date"),
            F.col("delivery_date").alias("latest_delivery_date"),
            F.col("delivery_status").alias("latest_delivery_status"),
            F.col("courier_partner").alias("courier_partner"),
            F.when(
                F.col("delivery_date").isNotNull(),
                F.datediff(F.col("delivery_date"), F.col("dispatch_date")),
            ).otherwise(F.lit(None).cast("int")).alias("delivery_duration_days"),
        )
    )

    agg_delivery = (
        clean_deliveries
        .groupBy("order_id")
        .agg(
            F.count("*").alias("delivery_attempt_count"),
            F.min("dispatch_date").alias("first_dispatch_date"),
        )
        .withColumn("has_multiple_deliveries", F.col("delivery_attempt_count") > 1)
    )

    return agg_delivery.join(latest_delivery, on="order_id", how="inner")


def integrate_datasets(
    orders_with_metrics: DataFrame,
    clean_customers: DataFrame,
    clean_products: DataFrame,
    clean_payments: DataFrame,
    clean_deliveries: DataFrame,
) -> IntegrationResult:
    """
    Join all five datasets at the order-line fact grain without row multiplication,
    and build reconciliation & exception DataFrames.
    """
    logger.info("=== STAGE: MULTI-SOURCE DATA INTEGRATION ===")

    pre_join_count = orders_with_metrics.count()
    pre_join_net_sales = float(
        orders_with_metrics.agg(F.coalesce(F.sum("net_sales"), F.lit(0.0))).first()[0]
    )

    # Select only needed columns from dimension tables BEFORE joining (projection pushdown)
    cust_dim = clean_customers.select(
        "customer_id",
        "customer_name",
        "email",
        F.col("city").alias("customer_home_city"),
        "customer_segment",
        "registration_date",
    )

    prod_dim = clean_products.select(
        "product_id",
        "product_name",
        "category",
        "raw_category",
        "unexpected_category_flag",
        "brand",
        "list_price",
        "active_flag",
    )

    pay_order_summary = aggregate_payments_to_order_grain(clean_payments)
    del_order_summary = aggregate_deliveries_to_order_grain(clean_deliveries)

    # Join strategy:
    #   - Broadcast LEFT JOIN for small master tables (products, customers) avoids shuffle
    #   - LEFT JOIN for order-level payment & delivery summaries prevents fan-out
    integrated = (
        orders_with_metrics
        .join(F.broadcast(cust_dim), on="customer_id", how="left")
        .join(F.broadcast(prod_dim), on="product_id", how="left")
        .join(pay_order_summary, on="order_id", how="left")
        .join(del_order_summary, on="order_id", how="left")
        .withColumn("customer_matched_flag", F.col("customer_name").isNotNull())
        .withColumn("product_matched_flag", F.col("product_name").isNotNull())
        .withColumn("payment_matched_flag", F.col("payment_count").isNotNull())
        .withColumn("delivery_matched_flag", F.col("delivery_attempt_count").isNotNull())
        .withColumn(
            "category_filled",
            F.coalesce(F.col("category"), F.lit("Unknown Product")),
        )
    )

    post_join_count = integrated.count()
    post_join_net_sales = float(
        integrated.agg(F.coalesce(F.sum("net_sales"), F.lit(0.0))).first()[0]
    )

    if post_join_count != pre_join_count:
        raise ValueError(
            f"Unexpected row multiplication detected! pre={pre_join_count}, post={post_join_count}"
        )

    sales_diff = round(post_join_net_sales - pre_join_net_sales, 2)
    logger.info(
        "Integration check OK | pre_rows=%d | post_rows=%d | pre_sales=%.2f | post_sales=%.2f | diff=%.2f",
        pre_join_count, post_join_count, pre_join_net_sales, post_join_net_sales, sales_diff,
    )

    # Exception / unmatched reports
    missing_customers = (
        integrated
        .filter(~F.col("customer_matched_flag"))
        .select("order_id", "order_date", "customer_id", "city", "channel", "net_sales")
        .distinct()
    )
    missing_products = (
        integrated
        .filter(~F.col("product_matched_flag"))
        .select("order_id", "order_date", "product_id", "quantity", "unit_price", "net_sales")
        .distinct()
    )

    # Order-level reconciliation headers
    order_headers = (
        orders_with_metrics
        .groupBy("order_id")
        .agg(
            F.min("order_date").alias("order_date"),
            F.first("customer_id").alias("customer_id"),
            F.first("city").alias("city"),
            F.round(F.sum("net_sales"), 2).alias("order_net_sales"),
        )
    )

    # Full-outer payment reconciliation captures BOTH missing payments and orphan payments
    payment_reconciliation = (
        order_headers
        .join(pay_order_summary, on="order_id", how="full_outer")
        .withColumn(
            "reconciliation_status",
            F.when(F.col("order_date").isNull(), F.lit("ORPHAN_PAYMENT_NO_ORDER"))
            .when(F.col("payment_count").isNull(), F.lit("MISSING_PAYMENT"))
            .when(F.col("has_multiple_payments"), F.lit("MULTI_PAYMENT_ORDER"))
            .when(
                F.abs(F.coalesce(F.col("successful_payment_amount"), F.lit(0.0)) - F.col("order_net_sales")) <= 1.0,
                F.lit("MATCHED_EXACT"),
            )
            .when(F.col("latest_payment_status").isin("FAILED", "PENDING", "REFUNDED"), F.lit("NON_SUCCESS_PAYMENT"))
            .otherwise(F.lit("AMOUNT_MISMATCH")),
        )
    )

    missing_payments = payment_reconciliation.filter(F.col("reconciliation_status") == "MISSING_PAYMENT")
    unmatched_payments = payment_reconciliation.filter(F.col("reconciliation_status") == "ORPHAN_PAYMENT_NO_ORDER")
    multi_payment_orders = payment_reconciliation.filter(F.col("has_multiple_payments") == True)  # noqa: E712

    # Full-outer delivery reconciliation captures missing & orphan deliveries
    delivery_reconciliation = (
        order_headers
        .join(del_order_summary, on="order_id", how="full_outer")
        .withColumn(
            "reconciliation_status",
            F.when(F.col("order_date").isNull(), F.lit("ORPHAN_DELIVERY_NO_ORDER"))
            .when(F.col("delivery_attempt_count").isNull(), F.lit("MISSING_DELIVERY"))
            .when(F.col("has_multiple_deliveries"), F.lit("MULTI_DELIVERY_ATTEMPT"))
            .otherwise(F.lit("MATCHED")),
        )
    )

    missing_deliveries = delivery_reconciliation.filter(F.col("reconciliation_status") == "MISSING_DELIVERY")
    unmatched_deliveries = delivery_reconciliation.filter(F.col("reconciliation_status") == "ORPHAN_DELIVERY_NO_ORDER")

    join_checks = {
        "pre_join_order_lines": pre_join_count,
        "post_join_order_lines": post_join_count,
        "row_multiplication_delta": post_join_count - pre_join_count,
        "pre_join_net_sales": round(pre_join_net_sales, 2),
        "post_join_net_sales": round(post_join_net_sales, 2),
        "net_sales_diff": sales_diff,
        "unique_clean_orders": order_headers.count(),
        "missing_customer_lines": missing_customers.count(),
        "missing_product_lines": missing_products.count(),
        "missing_payment_orders": missing_payments.count(),
        "unmatched_orphan_payment_orders": unmatched_payments.count(),
        "multi_payment_orders": multi_payment_orders.count(),
        "missing_delivery_orders": missing_deliveries.count(),
        "unmatched_orphan_delivery_orders": unmatched_deliveries.count(),
    }

    logger.info(
        "Unmatched summary | missing_cust=%d | missing_prod=%d | missing_pay=%d | orphan_pay=%d | multi_pay=%d | missing_del=%d | orphan_del=%d",
        join_checks["missing_customer_lines"],
        join_checks["missing_product_lines"],
        join_checks["missing_payment_orders"],
        join_checks["unmatched_orphan_payment_orders"],
        join_checks["multi_payment_orders"],
        join_checks["missing_delivery_orders"],
        join_checks["unmatched_orphan_delivery_orders"],
    )

    return IntegrationResult(
        integrated_orders=integrated,
        payment_order_summary=pay_order_summary,
        delivery_order_summary=del_order_summary,
        payment_reconciliation=payment_reconciliation,
        delivery_reconciliation=delivery_reconciliation,
        missing_customers=missing_customers,
        missing_products=missing_products,
        missing_payments=missing_payments,
        unmatched_payments=unmatched_payments,
        missing_deliveries=missing_deliveries,
        unmatched_deliveries=unmatched_deliveries,
        multi_payment_orders=multi_payment_orders,
        join_checks=join_checks,
    )
