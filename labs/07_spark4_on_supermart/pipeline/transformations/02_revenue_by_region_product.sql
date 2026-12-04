-- join broadcast + group by (shuffle #1)
CREATE MATERIALIZED VIEW revenue_by_region_product AS
SELECT s.region, o.product_id, sum(o.amount) AS revenue
FROM orders_clean o JOIN parquet.`/tmp/sm/stores` s ON o.store_id = s.store_id
GROUP BY s.region, o.product_id;
