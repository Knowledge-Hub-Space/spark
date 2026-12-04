-- window + lọc rank (shuffle #2)
CREATE MATERIALIZED VIEW top2_by_region AS
SELECT region, product_id, revenue, rk FROM (
  SELECT *, row_number() OVER (PARTITION BY region ORDER BY revenue DESC) AS rk
  FROM revenue_by_region_product) WHERE rk <= 2;
