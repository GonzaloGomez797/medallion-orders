CREATE OR REPLACE TABLE gold.daily_sales AS
SELECT
    ordered_on AS order_date,
    channel,
    COUNT(*) AS orders,
    COUNT(*) FILTER (WHERE status = 'delivered') AS delivered_orders,
    COALESCE(SUM(amount_pen) FILTER (WHERE status = 'delivered'), 0)::DECIMAL(18, 2)
        AS delivered_revenue_pen,
    ROUND(AVG(amount_pen) FILTER (WHERE status = 'delivered'), 2)::DECIMAL(18, 2)
        AS average_delivered_order_value_pen
FROM silver.orders
GROUP BY order_date, channel;
