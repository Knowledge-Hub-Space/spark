-- Bước "Stage 1" của core flow: đọc + lọc quý 4
CREATE MATERIALIZED VIEW orders_clean AS
SELECT order_id, store_id, product_id, amount, order_date
FROM parquet.`/tmp/sm/orders`
WHERE order_date >= '2026-10-01';
