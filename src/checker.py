"""
checker.py - grades a model answer by RUNNING it, not by reading it.

    from src.checker import check
    grade = check(("REJECT", predicted_where), ("REJECT", gold_where), "PERSON")

Two answers count as the same when they reject exactly the same rows of the
table (including all the edge-case rows). Possible grades:
    correct        same rejected rows as the gold answer
    wrong_result   runs, but rejects different rows
    should_refuse  gold says CANNOT_TRANSLATE but the model answered anyway
    bad_action     ACTION is missing or not REJECT / ACCEPT / CANNOT_TRANSLATE
    parse_error    not valid Spark SQL
    exec_error     valid SQL that fails when Spark runs it
"""
import sqlglot

from src.spark_env import get_spark


def reject_filter(action, where):
    """Fixed code (never written by the model) that turns an answer into 'rows to reject'."""
    if action == "REJECT":
        return f"({where})"
    if action == "ACCEPT":
        return f"NOT COALESCE(({where}), FALSE)"     # NULL means 'not proven valid' -> reject
    raise ValueError(f"unknown action {action}")


def rejected_ids(table, action, where, spark=None):
    spark = spark or get_spark()
    sql = f"SELECT row_id FROM {table} WHERE {reject_filter(action, where)}"
    return {r.row_id for r in spark.sql(sql).collect()}


def check(pred, gold, table, spark=None):
    """pred and gold are (action, where) pairs."""
    if gold[0] == "CANNOT_TRANSLATE":
        return "correct" if pred[0] == "CANNOT_TRANSLATE" else "should_refuse"
    if pred[0] not in ("REJECT", "ACCEPT"):
        return "bad_action"
    try:
        sqlglot.parse_one(f"SELECT row_id FROM {table} WHERE {pred[1]}", read="spark")
    except Exception:
        return "parse_error"
    try:
        p = rejected_ids(table, pred[0], pred[1], spark)
    except Exception:
        return "exec_error"
    g = rejected_ids(table, gold[0], gold[1], spark)
    return "correct" if p == g else "wrong_result"


def gold_strength(table, action, where, spark=None):
    """
    How many rows a gold answer rejects and accepts. A gold answer that rejects
    nothing (or everything) can't tell a right answer from a wrong one.
    """
    spark = spark or get_spark()
    total = spark.sql(f"SELECT COUNT(*) AS n FROM {table}").collect()[0].n
    rej = len(rejected_ids(table, action, where, spark))
    return rej, total - rej
