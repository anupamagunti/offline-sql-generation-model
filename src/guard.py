"""
guard.py - safety check that every model answer must pass before it touches data.

    from src.guard import guard
    ok, reason = guard("REJECT", "PERSON.Soc_Sec_num IS NULL", "PERSON", spark=spark)

Checks, in order:
  1. ACTION is REJECT, ACCEPT or CANNOT_TRANSLATE
  2. no ';' and no comments (they could smuggle in a second statement)
  3. it parses as Spark SQL
  4. no sub-queries (SELECT inside the condition)
  5. no dangerous functions (reflect / java_method call Java code)
  6. every column is written TABLE.column, and the column exists in the catalog
     (lambda variables like p in EXISTS(PERSON.Phones, p -> ...) are allowed)
  7. if a Spark session is given: Spark itself checks names, nested fields and types
     without running the query
"""
import sqlglot
from sqlglot import exp

from src.spark_env import allowed_columns

BANNED_FUNCTIONS = {"REFLECT", "JAVA_METHOD", "TRY_REFLECT"}


def guard(action, where, table, spark=None):
    if action == "CANNOT_TRANSLATE":
        return True, "model declined"
    if action not in ("REJECT", "ACCEPT"):
        return False, "ACTION must be REJECT or ACCEPT"
    if not where or not where.strip():
        return False, "WHERE is empty"
    if ";" in where or "--" in where or "/*" in where:
        return False, "semicolons and comments are not allowed"
    sql = f"SELECT row_id FROM {table} WHERE {where}"
    try:
        q = sqlglot.parse_one(sql, read="spark")
    except Exception:
        return False, "not valid Spark SQL"
    cond = q.args.get("where")
    if cond is None:
        return False, "no condition found"
    if cond.find(exp.Select) or cond.find(exp.Subquery):
        return False, "sub-queries are not allowed"
    for fn in cond.find_all(exp.Func):
        name = (fn.sql_name() if not isinstance(fn, exp.Anonymous) else fn.name).upper()
        if name in BANNED_FUNCTIONS:
            return False, f"function {name} is not allowed"

    lambda_vars = {v.name.upper() for lam in cond.find_all(exp.Lambda) for v in lam.expressions}
    allowed = allowed_columns(table)
    for col in cond.find_all(exp.Column):
        parts = [p.name for p in col.parts]
        if parts[0].upper() in lambda_vars:
            continue
        if len(parts) < 2:
            return False, f"use TABLE.column for {parts[0]}"
        if parts[0].upper() != table.upper():
            return False, f"only table {table} may be used (found {parts[0]})"
        if f"{parts[0]}.{parts[1]}".upper() not in allowed:
            return False, f"unknown column {parts[0]}.{parts[1]}"

    if spark is not None:
        try:
            spark.sql(sql).schema            # analysis only - nothing is executed
        except Exception as e:
            msg = str(e).strip().splitlines()[0][:160]
            return False, f"Spark rejected it: {msg}"
    return True, "ok"
