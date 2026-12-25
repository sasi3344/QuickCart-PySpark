-- Query: 01_total_sales_kpi
SELECT
            COUNT(DISTINCT order_id) AS total_orders,
            COUNT(*) AS total_order_lines,
            COUNT(DISTINCT customer_id) AS unique_customers,
            SUM(quantity) AS total_units_sold,
            ROUND(SUM(gross_amount), 2) AS total_gross_sales,
            ROUND(SUM(discount_amount), 2) AS total_discounts,
            ROUND(SUM(net_sales), 2) AS total_net_sales,
            ROUND(SUM(net_sales) / COUNT(DISTINCT order_id), 2) AS avg_order_value
        FROM orders_integrated;

-- Query: 02_daily_revenue
SELECT
            order_date,
            COUNT(DISTINCT order_id) AS total_orders,
            SUM(quantity) AS units_sold,
            ROUND(SUM(net_sales), 2) AS daily_net_sales
        FROM orders_integrated
        GROUP BY order_date
        ORDER BY order_date;

-- Query: 03_monthly_revenue
SELECT
            order_month,
            COUNT(DISTINCT order_id) AS total_orders,
            COUNT(DISTINCT customer_id) AS active_customers,
            ROUND(SUM(gross_amount), 2) AS gross_sales,
            ROUND(SUM(discount_amount), 2) AS total_discount,
            ROUND(SUM(net_sales), 2) AS monthly_net_sales
        FROM orders_integrated
        GROUP BY order_month
        ORDER BY order_month;

-- Query: 04_category_performance
SELECT
            category_filled AS category,
            COUNT(DISTINCT order_id) AS orders_count,
            SUM(quantity) AS units_sold,
            ROUND(SUM(net_sales), 2) AS net_sales,
            ROUND(SUM(net_sales) * 100.0 / SUM(SUM(net_sales)) OVER (), 2) AS share_pct
        FROM orders_integrated
        GROUP BY category_filled
        ORDER BY net_sales DESC;

-- Query: 05_channel_performance
SELECT
            channel,
            COUNT(DISTINCT order_id) AS orders_count,
            COUNT(DISTINCT customer_id) AS unique_customers,
            ROUND(SUM(net_sales), 2) AS net_sales,
            ROUND(SUM(net_sales) / COUNT(DISTINCT order_id), 2) AS avg_order_value
        FROM orders_integrated
        GROUP BY channel
        ORDER BY net_sales DESC;

-- Query: 06_top_10_products_per_category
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
        ORDER BY category, rn;

-- Query: 07_top_10_customers_per_city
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
        ORDER BY city, rn;

-- Query: 08_customer_lifetime_value_segments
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
        ORDER BY segment_total_revenue DESC;

-- Query: 09_payment_reconciliation
SELECT
            reconciliation_status,
            COUNT(*) AS order_count,
            ROUND(SUM(COALESCE(order_net_sales, 0)), 2) AS order_net_sales_sum,
            ROUND(SUM(COALESCE(successful_payment_amount, 0)), 2) AS successful_payment_sum
        FROM payment_reconciliation
        GROUP BY reconciliation_status
        ORDER BY order_count DESC;

-- Query: 10_delivery_performance
SELECT
            courier_partner,
            COUNT(*) AS total_deliveries,
            SUM(CASE WHEN delivery_status = 'DELIVERED' THEN 1 ELSE 0 END) AS delivered_count,
            ROUND(AVG(CASE WHEN delivery_date IS NOT NULL AND delivery_date >= dispatch_date
                           THEN DATEDIFF(delivery_date, dispatch_date) END), 2) AS avg_delivery_days
        FROM deliveries_clean
        GROUP BY courier_partner
        ORDER BY avg_delivery_days ASC;

-- Query: 11_data_quality_issues
SELECT
            source_dataset,
            issue_category,
            rejection_reason,
            issue_count
        FROM dq_summary
        ORDER BY source_dataset, issue_count DESC;