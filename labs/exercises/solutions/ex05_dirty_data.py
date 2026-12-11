"""Lời giải bài 5."""
import pathlib
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
from grader import grade  # noqa: E402

TOTAL_SQL = "SELECT sum(try_cast(amount_str AS DOUBLE)) FROM raw"
BAD_ROWS_SQL = "SELECT order_id FROM raw WHERE amount_str IS NOT NULL AND try_cast(amount_str AS DOUBLE) IS NULL"


if __name__ == "__main__":
    grade(5, globals())
