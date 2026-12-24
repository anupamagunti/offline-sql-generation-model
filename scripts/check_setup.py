"""
check_setup.py - one command that proves Steps 0-3 are working.

Run from the project folder (after python scripts/gen_data.py):
    python scripts/check_setup.py

Every line prints PASS or FAIL. The last line tells you if everything passed.
"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

results = []

def report(ok, label, detail=""):
    results.append(ok)
    print(f"  {'PASS' if ok else 'FAIL'}  {label}" + (f"  ({detail})" if detail else ""))


print("\n1. Software")
import pyspark
report(pyspark.__version__.startswith("4."), "PySpark 4.x installed", pyspark.__version__)
from src.spark_env import get_spark, load_tables, tables, ANSI_ENABLED
spark = get_spark()
jv = spark.sparkContext._jvm.java.lang.System.getProperty("java.version")
report(int(jv.split(".")[0]) in (17, 21), "Java 17 or 21 used by Spark", jv)
print(f"        ANSI mode: {'ON (Spark 4 default)' if ANSI_ENABLED else 'OFF (DQ_ANSI=false)'}")

print("\n2. Data lake")
load_tables(spark)
for t in tables():
    n = spark.sql(f"SELECT COUNT(*) AS n FROM {t}").collect()[0].n
    e = spark.sql(f"SELECT COUNT(*) AS n FROM {t} WHERE _edge IS NOT NULL").collect()[0].n
    report(n > 300 if t != "EMPLOYEE" else n > 150, f"{t:<9} loaded", f"{n} rows, {e} edge-case rows")
types = {f.name: f.dataType.typeName() for f in spark.table("PERSON").schema.fields}
report(types.get("Name") == "struct" and types.get("Phones") == "array" and types.get("Preferences") == "map",
       "nested columns present (STRUCT, ARRAY, MAP)")

print("\n3. Checker (grades by running the SQL)")
from src.checker import check, gold_strength
ssn_gold = ("REJECT",
    "PERSON.Soc_Sec_num IS NULL OR TRIM(PERSON.Soc_Sec_num) = '' "
    "OR TRIM(PERSON.Soc_Sec_num) IN ('000000000','111111111','222222222','123456789','987654321') "
    "OR SUBSTR(TRIM(PERSON.Soc_Sec_num), 1, 1) = '9'")
rej, acc = gold_strength("PERSON", *ssn_gold)
report(rej > 0 and acc > 0, "SSN rule rejects some rows and accepts others", f"{rej} rejected, {acc} accepted")
report(check(ssn_gold, ssn_gold, "PERSON") == "correct", "SSN rule vs itself -> correct")
no_null = ("REJECT", ssn_gold[1].replace("PERSON.Soc_Sec_num IS NULL OR ", ""))
report(check(no_null, ssn_gold, "PERSON") == "wrong_result", "SSN rule without the NULL check -> wrong_result")
no_trim = ("REJECT", ssn_gold[1].replace("TRIM(PERSON.Soc_Sec_num) = ''", "PERSON.Soc_Sec_num = ''"))
report(check(no_trim, ssn_gold, "PERSON") == "wrong_result", "SSN rule without TRIM for blanks -> wrong_result")

phone_gold = ("ACCEPT", "FORALL(PERSON.Phones, p -> p.Phone_Num RLIKE '^[0-9]{10}$')")
rej, acc = gold_strength("PERSON", *phone_gold)
report(rej > 0 and acc > 0, "nested ACCEPT rule (every phone is 10 digits) works", f"{rej} rejected, {acc} accepted")
phone_first_only = ("ACCEPT", "TRY_ELEMENT_AT(PERSON.Phones, 1).Phone_Num RLIKE '^[0-9]{10}$'")
report(check(phone_first_only, phone_gold, "PERSON") == "wrong_result",
       "checking only the first phone -> wrong_result")
crashy = ("ACCEPT", "PERSON.Phones[0].Phone_Num RLIKE '^[0-9]{10}$'")
report(check(crashy, phone_gold, "PERSON") == ("exec_error" if ANSI_ENABLED else "wrong_result"),
       "Phones[0] on an empty list crashes under ANSI -> exec_error (use TRY_ELEMENT_AT)")
same_as_reject = ("REJECT", "EXISTS(PERSON.Phones, p -> NOT COALESCE(p.Phone_Num RLIKE '^[0-9]{10}$', FALSE)) "
                            "OR PERSON.Phones IS NULL")
report(check(same_as_reject, phone_gold, "PERSON") in ("correct", "wrong_result"),
       "REJECT form of the phone rule runs", check(same_as_reject, phone_gold, "PERSON"))

print("\n4. Guard (blocks unsafe or malformed answers)")
from src.guard import guard
ok_cases = [
    ("plain column", "REJECT", "PERSON.Soc_Sec_num IS NULL", "PERSON"),
    ("record field", "REJECT", "TRIM(PERSON.Name.First_Name) = ''", "PERSON"),
    ("list with lambda", "ACCEPT", "FORALL(PERSON.Phones, p -> p.Phone_Num RLIKE '^[0-9]{10}$')", "PERSON"),
    ("map key", "REJECT", "PERSON.Preferences['lang'] IS NULL", "PERSON"),
    ("sum over a list", "REJECT",
     "CLAIM.Paid_Amt <> AGGREGATE(CLAIM.Payments, CAST(0 AS DECIMAL(38,2)), (acc, x) -> acc + x.Pay_Amt)", "CLAIM"),
    ("model declined", "CANNOT_TRANSLATE", "", "PERSON"),
]
for label, a, w, t in ok_cases:
    ok, why = guard(a, w, t, spark=spark)
    report(ok, f"allowed: {label}", why)
bad_cases = [
    ("second statement", "REJECT", "PERSON.Soc_Sec_num IS NULL; DROP TABLE PERSON", "PERSON"),
    ("comment", "REJECT", "PERSON.Soc_Sec_num IS NULL -- hi", "PERSON"),
    ("sub-query", "REJECT", "PERSON.Soc_Sec_num IN (SELECT Tax_Id FROM EMPLOYEE)", "PERSON"),
    ("other table", "REJECT", "EMPLOYEE.Tax_Id IS NULL", "PERSON"),
    ("unqualified column", "REJECT", "Soc_Sec_num IS NULL", "PERSON"),
    ("unknown column", "REJECT", "PERSON.Credit_Score < 600", "PERSON"),
    ("unknown nested field", "REJECT", "PERSON.Name.Nick_Name IS NULL", "PERSON"),
    ("Java call", "REJECT", "reflect('java.lang.Runtime', 'getRuntime') IS NOT NULL", "PERSON"),
    ("bad ACTION", "DELETE", "PERSON.Soc_Sec_num IS NULL", "PERSON"),
    ("empty WHERE", "REJECT", "", "PERSON"),
]
for label, a, w, t in bad_cases:
    ok, why = guard(a, w, t, spark=spark)
    report(not ok, f"blocked: {label}", why)

print()
if all(results):
    print(f"ALL {len(results)} CHECKS PASSED - Steps 0-3 are working.")
else:
    print(f"{results.count(False)} of {len(results)} checks FAILED - see the FAIL lines above.")
    sys.exit(1)
