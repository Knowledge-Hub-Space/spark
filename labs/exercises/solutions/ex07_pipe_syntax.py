"""Lời giải bài 7."""
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
from grader import grade  # noqa: E402

QUERY = """
FROM orders
|> WHERE order_date >= '2026-10-01'
|> JOIN stores USING (store_id)
|> AGGREGATE sum(amount) AS revenue GROUP BY region, product_id
|> EXTEND row_number() OVER (PARTITION BY region ORDER BY revenue DESC) AS rk
|> WHERE rk <= 2
|> DROP rk
"""


if __name__ == "__main__":
    grade(7, globals())
