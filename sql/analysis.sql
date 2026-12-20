-- Completed-order revenue by region
SELECT region, COUNT(*) AS completed_orders, SUM(quantity) AS units_sold,
       ROUND(SUM(net_revenue), 2) AS net_revenue
FROM clean_sales
WHERE status = 'Completed'
GROUP BY region
ORDER BY net_revenue DESC;

-- Completed-order revenue by product
SELECT product, COUNT(*) AS completed_orders, SUM(quantity) AS units_sold,
       ROUND(SUM(net_revenue), 2) AS net_revenue
FROM clean_sales
WHERE status = 'Completed'
GROUP BY product
ORDER BY net_revenue DESC;

-- Monthly completed-order trend
SELECT substr(order_date, 1, 7) AS month, COUNT(*) AS completed_orders,
       SUM(quantity) AS units_sold, ROUND(SUM(net_revenue), 2) AS net_revenue
FROM clean_sales
WHERE status = 'Completed'
GROUP BY month
ORDER BY month;

-- Data-quality check: why rows were quarantined
SELECT rejection_reason, COUNT(*) AS rows_rejected
FROM rejected_rows
GROUP BY rejection_reason
ORDER BY rows_rejected DESC;
