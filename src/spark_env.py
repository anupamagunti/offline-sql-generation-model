"""
spark_env.py - starts Spark on your laptop and loads the dummy tables.

Other code uses it like this:
    from src.spark_env import get_spark, load_tables, catalog
    spark = get_spark()
    load_tables(spark)
    spark.sql("SELECT COUNT(*) FROM PERSON").show()

You normally don't edit this file. The only setting you may change is ANSI
mode (see ANSI_ENABLED below), to match your company's production Spark.
"""
import os
import pandas as pd

os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")    # avoids slow hostname lookups on Macs

PROJECT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CATALOG_CSV = os.path.join(PROJECT, "catalog", "columns.csv")
LAKE_DIR = os.path.join(PROJECT, "catalog", "lake")        # Parquet tables live here

# Spark 4 default is ANSI on (bad casts raise errors).
# Production on Spark 3.x?  Run with:  export DQ_ANSI=false
ANSI_ENABLED = os.environ.get("DQ_ANSI", "true").lower() != "false"

catalog = pd.read_csv(CATALOG_CSV, dtype=str).fillna("")

_spark = None


def get_spark():
    """Start (once) and return a local Spark session."""
    global _spark
    if _spark is None:
        from pyspark.sql import SparkSession
        _spark = (SparkSession.builder
                  .master("local[2]")
                  .appName("dq-rule-llm")
                  .config("spark.sql.session.timeZone", "UTC")
                  .config("spark.sql.ansi.enabled", str(ANSI_ENABLED).lower())
                  .config("spark.ui.showConsoleProgress", "false")
                  .config("spark.sql.shuffle.partitions", "4")
                  .getOrCreate())
        _spark.sparkContext.setLogLevel("OFF")          # errors still reach Python as exceptions
        import logging
        for name in ("py4j", "pyspark", "SQLQueryContextLogger"):
            logging.getLogger(name).setLevel(logging.CRITICAL)
    return _spark


def tables():
    """Table names in the catalog, in file order."""
    return list(dict.fromkeys(catalog["table"]))


def top_level_columns(table):
    """Rows of the catalog for real columns (not the 'Name.First_Name' sub-field notes)."""
    c = catalog[catalog["table"] == table]
    return c[~c["column"].str.contains(r"\.")]


def schema_ddl(table):
    """Spark schema for a table, e.g. 'row_id BIGINT, Name STRUCT<...>, ...'."""
    cols = top_level_columns(table)
    parts = [f"`{c}` {t}" for c, t in zip(cols["column"], cols["type"])]
    parts.append("`_edge` STRING")            # why an edge-case row exists (not shown to the model)
    return ", ".join(parts)


def load_tables(spark=None):
    """Register every table from catalog/lake as a Spark view with the same name."""
    spark = spark or get_spark()
    for t in tables():
        path = os.path.join(LAKE_DIR, t)
        if not os.path.isdir(path):
            raise FileNotFoundError(
                f"No data for {t} at {path}. Run:  python scripts/gen_data.py")
        spark.read.parquet(path).createOrReplaceTempView(t)
    return spark


def allowed_columns(table):
    """Upper-case 'TABLE.COLUMN' names the model may use for this table."""
    return {f"{table}.{c}".upper() for c in top_level_columns(table)["column"]}


def column_block(table, columns=None):
    """
    The column list shown to the model in the prompt.
    columns: top-level column names to include (default: all except technical ones).
    Sub-field notes (e.g. Name.First_Name) are listed under their parent.
    """
    c = catalog[catalog["table"] == table]
    tops = top_level_columns(table)
    if columns is None:
        columns = [x for x in tops["column"] if x not in ("row_id", "Load_Ts", "Load_Dt")]
    lines = []
    for col in columns:
        row = tops[tops["column"] == col].iloc[0]
        lines.append(f"{table}.{col}  {row['type']}  -- {row['description']}")
        subs = c[c["column"].str.startswith(col + ".")]
        for _, s in subs.iterrows():
            lines.append(f"    .{s['column'][len(col) + 1:]}  {s['type']}  -- {s['description']}")
    return "\n".join(lines)
