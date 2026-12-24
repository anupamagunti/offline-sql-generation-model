"""
peek.py - look inside one table of the fake data lake.

    python scripts/peek.py PERSON          # structure + 5 normal rows + 15 edge-case rows
    python scripts/peek.py CLAIM 40        # show 40 edge-case rows instead of 15
"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from src.spark_env import get_spark, load_tables, tables

table = (sys.argv[1] if len(sys.argv) > 1 else "PERSON").upper()
n_edge = int(sys.argv[2]) if len(sys.argv) > 2 else 15
if table not in tables():
    sys.exit(f"Unknown table {table}. Choose one of: {', '.join(tables())}")
spark = load_tables(get_spark())

print(f"\n=== {table}: structure ===")
spark.table(table).printSchema()
print(f"=== {table}: 5 normal rows ===")
spark.sql(f"SELECT * FROM {table} WHERE _edge IS NULL ORDER BY row_id LIMIT 5").show(truncate=40, vertical=True)
print(f"=== {table}: {n_edge} edge-case rows (the _edge column says what was broken) ===")
spark.sql(f"SELECT row_id, _edge FROM {table} WHERE _edge IS NOT NULL ORDER BY row_id LIMIT {n_edge}").show(n_edge, truncate=False)
