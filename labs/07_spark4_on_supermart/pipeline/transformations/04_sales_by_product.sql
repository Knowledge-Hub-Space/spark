-- nhánh độc lập: không phụ thuộc revenue_by_region_product, có thể chạy song song
CREATE MATERIALIZED VIEW sales_by_product AS
SELECT product_id, count(*) AS n_orders, sum(amount) AS revenue FROM orders_clean GROUP BY product_id;
