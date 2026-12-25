"""
Step 12 - Spark SQL Analytics & Cross-Verification.

Registers Spark SQL temporary views for every curated dataset and executes
all required business, reconciliation, and data-quality SQL queries, saving
their results as flat CSV files under `output/sql_reports/`.

Also verifies that the SQL Window top-product and top-customer rankings
match independent GROUP BY aggregates (PDF Page 6 validation requirement).
"""

from __future__ import annotations

import json
import logging
from typing import Any, Dict

from pyspark.sql import DataFrame, SparkSession

from src.config import PipelineConfig
from src.storage import export_small_csv

logger = logging.getLogger("quickcart.sql_analytics")


SQL_QUERIES: Dict[str, str] = {
    "01_total_sales_kpi": """
        SELECT
            COUNT(DISTINCT order_id) AS total_orders,
            COUNT(*) AS total_order_lines,
            COUNT(DISTINCT customer_id) AS unique_customers,
            SUM(quantity) AS total_units_sold,
            ROUND(SUM(gross_amount), 2) AS total_gross_sales,
            ROUND(SUM(discount_amount), 2) AS total_discounts,
            ROUND(SUM(net_sales), 2) AS total_net_sales,
            ROUND(SUM(net_sales) / COUNT(DISTINCT order_id), 2) AS avg_order_value
        FROM orders_integrated
    """,
    "02_daily_revenue": """
        SELECT
            order_date,
            COUNT(DISTINCT order_id) AS total_orders,
            SUM(quantity) AS units_sold,
            ROUND(SUM(net_sales), 2) AS daily_net_sales
        FROM orders_integrated
        GROUP BY order_date
        ORDER BY order_date
    """,
    "03_monthly_revenue": """
        SELECT
            order_month,
            COUNT(DISTINCT order_id) AS total_orders,
            COUNT(DISTINCT customer_id) AS active_customers,
            ROUND(SUM(gross_amount), 2) AS gross_sales,
            ROUND(SUM(discount_amount), 2) AS total_discount,
            ROUND(SUM(net_sales), 2) AS monthly_net_sales
        FROM orders_integrated
        GROUP BY order_month
        ORDER BY order_month
    """,
    "04_category_performance": """
        SELECT
            category_filled AS category,
            COUNT(DISTINCT order_id) AS orders_count,
            SUM(quantity) AS units_sold,
            ROUND(SUM(net_sales), 2) AS net_sales,
            ROUND(SUM(net_sales) * 100.0 / SUM(SUM(net_sales)) OVER (), 2) AS share_pct
        FROM orders_integrated
        GROUP BY category_filled
        ORDER BY net_sales DESC
    """,
    "05_channel_performance": """
        SELECT
            channel,
            COUNT(DISTINCT order_id) AS orders_count,
            COUNT(DISTINCT customer_id) AS unique_customers,
            ROUND(SUM(net_sales), 2) AS net_sales,
            ROUND(SUM(net_sales) / COUNT(DISTINCT order_id), 2) AS avg_order_value
        FROM orders_integrated
        GROUP BY channel
        ORDER BY net_sales DESC
    """,
    "06_top_10_products_per_category": """
        WITH prod_agg AS (
            SELECT
                category_filled AS category,
                product_id,
                COALESCE(product_name, 'UNKNOWN_PRODUCT') AS product_name,
                SUM(quantity) AS units_sold,
                ROUND(SUM(net_sales), 2) AS total_net_sales
            FROM orders_integrated
            GROUP BY category_filled, product_id, COALESCE(product_name, 'UNKNOWN_PRODUCT')
        ),
        ranked AS (
            SELECT
                *,
                ROW_NUMBER() OVER (PARTITION BY category ORDER BY total_net_sales DESC, product_id ASC) AS rn
            FROM prod_agg
        )
        SELECT category, rn, product_id, product_name, units_sold, total_net_sales
        FROM ranked
        WHERE rn <= 10
        ORDER BY category, rn
    """,
    "07_top_10_customers_per_city": """
        WITH cust_agg AS (
            SELECT
                COALESCE(customer_home_city, city) AS city,
                customer_id,
                COALESCE(customer_name, 'UNKNOWN_CUSTOMER') AS customer_name,
                COUNT(DISTINCT order_id) AS order_count,
                ROUND(SUM(net_sales), 2) AS lifetime_spend
            FROM orders_integrated
            GROUP BY COALESCE(customer_home_city, city), customer_id, COALESCE(customer_name, 'UNKNOWN_CUSTOMER')
        ),
        ranked AS (
            SELECT
                *,
                ROW_NUMBER() OVER (PARTITION BY city ORDER BY lifetime_spend DESC, customer_id ASC) AS rn
            FROM cust_agg
        )
        SELECT city, rn, customer_id, customer_name, order_count, lifetime_spend
        FROM ranked
        WHERE rn <= 10
        ORDER BY city, rn
    """,
    "08_customer_lifetime_value_segments": """
        WITH clv AS (
            SELECT
                customer_id,
                COALESCE(customer_segment, 'Unknown') AS segment,
                COUNT(DISTINCT order_id) AS order_count,
                SUM(net_sales) AS total_spend
            FROM orders_integrated
            GROUP BY customer_id, COALESCE(customer_segment, 'Unknown')
        )
        SELECT
            segment,
            COUNT(*) AS customers,
            ROUND(AVG(order_count), 2) AS avg_orders_per_customer,
            ROUND(AVG(total_spend), 2) AS avg_clv,
            ROUND(SUM(total_spend), 2) AS segment_total_revenue,
            SUM(CASE WHEN order_count > 1 THEN 1 ELSE 0 END) AS repeat_customers
        FROM clv
        GROUP BY segment
        ORDER BY segment_total_revenue DESC
    """,
    "09_payment_reconciliation": """
        SELECT
            reconciliation_status,
            COUNT(*) AS order_count,
            ROUND(SUM(COALESCE(order_net_sales, 0)), 2) AS order_net_sales_sum,
            ROUND(SUM(COALESCE(successful_payment_amount, 0)), 2) AS successful_payment_sum
        FROM payment_reconciliation
        GROUP BY reconciliation_status
        ORDER BY order_count DESC
    """,
    "10_delivery_performance": """
        SELECT
            courier_partner,
            COUNT(*) AS total_deliveries,
            SUM(CASE WHEN delivery_status = 'DELIVERED' THEN 1 ELSE 0 END) AS delivered_count,
            ROUND(AVG(CASE WHEN delivery_date IS NOT NULL AND delivery_date >= dispatch_date
                           THEN DATEDIFF(delivery_date, dispatch_date) END), 2) AS avg_delivery_days
        FROM deliveries_clean
        GROUP BY courier_partner
        ORDER BY avg_delivery_days ASC
    """,
    "11_data_quality_issues": """
        SELECT
            source_dataset,
            issue_category,
            rejection_reason,
            issue_count
        FROM dq_summary
        ORDER BY source_dataset, issue_count DESC
    """,
}


def run_sql_analytics(
    spark: SparkSession,
    config: PipelineConfig,
    views: Dict[str, DataFrame],
    window_top_products: DataFrame,
    window_top_customers: DataFrame,
) -> Dict[str, Any]:
    """Register Spark SQL temp views, execute all queries, save outputs, and verify rankings."""
    logger.info("=== STAGE: SPARK SQL ANALYTICS ===")
    for view_name, df in views.items():
        df.createOrReplaceTempView(view_name)

    sql_dir = config.paths.sql_reports_dir
    sql_dir.mkdir(parents=True, exist_ok=True)
    results_summary: Dict[str, Any] = {}

    for query_name, sql_text in SQL_QUERIES.items():
        res_df = spark.sql(sql_text)
        row_count = export_small_csv(res_df, sql_dir / f"{query_name}.csv")
        results_summary[query_name] = {
            "row_count": row_count,
            "output_csv": str(sql_dir / f"{query_name}.csv"),
        }
        logger.info("SQL %-36s | rows=%d", query_name, row_count)

    # Independent cross-check: SQL Top-10 products vs DataFrame Window Top-10 products
    sql_top_prod_df = spark.sql(SQL_QUERIES["06_top_10_products_per_category"])
    sql_prod_set = {(r["category"], r["rn"], r["product_id"]) for r in sql_top_prod_df.collect()}
    df_prod_set = {(r["category"], r["row_num"], r["product_id"]) for r in window_top_products.collect()}
    prod_ranking_match = sql_prod_set == df_prod_set

    sql_top_cust_df = spark.sql(SQL_QUERIES["07_top_10_customers_per_city"])
    sql_cust_set = {(r["city"], r["rn"], r["customer_id"]) for r in sql_top_cust_df.collect()}
    df_cust_set = {(r["city"], r["row_num"], r["customer_id"]) for r in window_top_customers.collect()}
    cust_ranking_match = sql_cust_set == df_cust_set

    # Save executed SQL query catalog for documentation
    queries_sql_path = sql_dir / "quickcart_queries.sql"
    queries_sql_path.write_text(
        "\n\n".join(f"-- Query: {name}\n{sql.strip()};" for name, sql in SQL_QUERIES.items()),
        encoding="utf-8",
    )

    verification = {
        "queries_executed": len(SQL_QUERIES),
        "top_10_products_sql_vs_df_match": prod_ranking_match,
        "top_10_customers_sql_vs_df_match": cust_ranking_match,
        "details": results_summary,
    }
    (sql_dir / "sql_verification.json").write_text(json.dumps(verification, indent=2), encoding="utf-8")

    logger.info(
        "SQL ranking verification | products_match=%s | customers_match=%s",
        prod_ranking_match, cust_ranking_match,
    )
    return verification
