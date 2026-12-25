"""
Mission 5 - PySpark Window Functions.

Implements all four required analytical window tasks:
  A. Top 10 products within each category
     - partitionBy("category"), orderBy(total_net_sales DESC, product_id ASC)
     - Uses row_number(), rank(), and dense_rank()
  B. Top 10 customers within each city
     - partitionBy("city"), orderBy(lifetime_spend DESC, customer_id ASC)
     - Uses row_number(), rank(), and dense_rank()
  C. Running (cumulative) daily revenue
     - orderBy("order_date") with ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
     - Uses sum().over() plus 7-day moving average
  D. Latest order for each customer
     - partitionBy("customer_id"), orderBy(order_date DESC, order_id DESC)
     - Uses row_number() == 1

Key concept:
  - `partitionBy()` splits rows into logical groups WITHOUT collapsing rows (unlike groupBy).
  - `orderBy()` sorts rows inside each partition so rankings and running totals behave deterministically.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

logger = logging.getLogger("quickcart.window_functions")


@dataclass
class WindowResult:
    """Container holding all four required window-function outputs."""

    top_10_products_per_category: DataFrame
    top_10_customers_per_city: DataFrame
    running_daily_revenue: DataFrame
    latest_customer_order: DataFrame


def compute_window_analytics(
    product_performance: DataFrame,
    customer_performance: DataFrame,
    daily_sales: DataFrame,
    order_level_facts: DataFrame,
) -> WindowResult:
    """Execute all four window-function analytical tasks."""
    logger.info("=== STAGE: WINDOW FUNCTIONS ===")

    # A. Top 10 products within each category
    prod_win = Window.partitionBy("category").orderBy(
        F.col("total_net_sales").desc(), F.col("product_id").asc()
    )
    top_10_products_per_category = (
        product_performance
        .withColumn("row_num", F.row_number().over(prod_win))
        .withColumn("rank", F.rank().over(prod_win))
        .withColumn("dense_rank", F.dense_rank().over(prod_win))
        .filter(F.col("row_num") <= 10)
        .orderBy("category", "row_num")
    )

    # B. Top 10 customers within each city
    cust_win = Window.partitionBy("city").orderBy(
        F.col("lifetime_spend").desc(), F.col("customer_id").asc()
    )
    top_10_customers_per_city = (
        customer_performance
        .withColumn("row_num", F.row_number().over(cust_win))
        .withColumn("rank", F.rank().over(cust_win))
        .withColumn("dense_rank", F.dense_rank().over(cust_win))
        .filter(F.col("row_num") <= 10)
        .orderBy("city", "row_num")
    )

    # C. Running daily revenue (cumulative sum + 7-day rolling average)
    cum_win = (
        Window
        .orderBy("order_date")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    rolling_7d_win = (
        Window
        .orderBy("order_date")
        .rowsBetween(-6, Window.currentRow)
    )
    running_daily_revenue = (
        daily_sales
        .withColumn("cumulative_revenue", F.round(F.sum("net_sales").over(cum_win), 2))
        .withColumn("cumulative_orders", F.sum("total_orders").over(cum_win))
        .withColumn("rolling_7d_avg_revenue", F.round(F.avg("net_sales").over(rolling_7d_win), 2))
        .orderBy("order_date")
    )

    # D. Latest order for each customer
    latest_ord_win = Window.partitionBy("customer_id").orderBy(
        F.col("order_date").desc(), F.col("order_id").desc()
    )
    latest_customer_order = (
        order_level_facts
        .withColumn("_rn", F.row_number().over(latest_ord_win))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .withColumnRenamed("order_id", "latest_order_id")
        .withColumnRenamed("order_date", "latest_order_date")
        .withColumnRenamed("order_net_sales", "latest_order_net_sales")
        .orderBy("customer_id")
    )

    logger.info(
        "Window metrics ready | top_prod_rows=%d | top_cust_rows=%d | running_days=%d | latest_ord_custs=%d",
        top_10_products_per_category.count(),
        top_10_customers_per_city.count(),
        running_daily_revenue.count(),
        latest_customer_order.count(),
    )

    return WindowResult(
        top_10_products_per_category=top_10_products_per_category,
        top_10_customers_per_city=top_10_customers_per_city,
        running_daily_revenue=running_daily_revenue,
        latest_customer_order=latest_customer_order,
    )
