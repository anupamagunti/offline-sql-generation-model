"""
try_rule.py - test one ACTION + WHERE against the fake data, before you save it as a gold answer.

    python scripts/try_rule.py PERSON REJECT "PERSON.Soc_Sec_num IS NULL OR TRIM(PERSON.Soc_Sec_num) = ''"
    python scripts/try_rule.py PERSON ACCEPT "FORALL(PERSON.Phones, p -> p.Phone_Num RLIKE '^[0-9]{10}$')"

Tip: wrap the WHERE in double quotes "..." and use single quotes '...' inside it.

It prints
  - the guard verdict (is this answer allowed at all?)
  - how many rows are rejected and accepted
  - up to 25 rejected rows with the reason they exist (_edge)
  - a warning if the rule rejects nothing or everything (then it can't be graded)
"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from src.spark_env import get_spark, load_tables, tables
from src.guard import guard
from src.checker import reject_filter

if len(sys.argv) != 4:
    sys.exit(__doc__)
table, action, where = sys.argv[1].upper(), sys.argv[2].upper(), sys.argv[3]
if table not in tables():
    sys.exit(f"Unknown table {table}. Choose one of: {', '.join(tables())}")
spark = load_tables(get_spark())

ok, why = guard(action, where, table, spark=spark)
print(f"\nGuard: {'OK' if ok else 'BLOCKED'} - {why}")
if not ok or action == "CANNOT_TRANSLATE":
    sys.exit(0 if ok else 1)

flt = reject_filter(action, where)
print(f"Reject filter built by code:\n  {flt}\n")
try:
    rejected = spark.sql(f"SELECT row_id, _edge FROM {table} WHERE {flt} ORDER BY row_id")
    n_rej = rejected.count()
except Exception as e:
    sys.exit(f"Spark could not run it: {str(e).splitlines()[0][:200]}")
total = spark.table(table).count()
print(f"Rejected {n_rej} of {total} rows   (accepted {total - n_rej})")
normal_rej = rejected.filter("_edge IS NULL").count()
print(f"  of which normal rows: {normal_rej}   edge-case rows: {n_rej - normal_rej}\n")
rejected.show(25, truncate=False)
if n_rej == 0 or n_rej == total:
    print("WARNING: this rule rejects nothing or everything, so it cannot tell right answers from wrong ones.")
    print("         Check the WHERE, or add edge-case rows for it in scripts/gen_data.py.")
