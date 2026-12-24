"""
gen_data.py - creates the fake "data lake" for the project.

Run from the project folder:
    python scripts/gen_data.py

What it does
  1. Makes normal, valid-looking fake rows for every table in catalog/columns.csv
     (PERSON 300, ADDRESS 300, POLICY 300, CLAIM 300, EMPLOYEE 150).
  2. Adds EDGE-CASE rows: copies of normal rows with one value broken on purpose
     (NULL, blank, spaces, wrong code, impossible date, empty list, bad element
     inside a list, missing map key, end date before start date, ...).
     Each one says why it exists in the _edge column.
  3. Writes a readable copy:  catalog/data/<TABLE>.jsonl   (one JSON row per line)
  4. Writes the real tables:  catalog/lake/<TABLE>/Load_Dt=.../*.parquet
     (Parquet, partitioned by load date, like a real data lake)

The same seed is used every time, so you always get exactly the same data.
All values are fake. Phone numbers use the fictional 555 exchange and emails
use example.org / example.com, so nothing points at a real person.
"""
import copy, json, os, random, re, shutil, sys
from datetime import date, datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from faker import Faker
from src.spark_env import PROJECT, LAKE_DIR, catalog, get_spark, schema_ddl, tables

SEED = 42
rnd = random.Random(SEED)
fake = Faker("en_US")
Faker.seed(SEED)

DATA_DIR = os.path.join(PROJECT, "catalog", "data")
LOAD_DATES = [date(2026, 11, 1), date(2026, 11, 15), date(2026, 12, 1)]
STATES = ["TX", "CA", "NY", "FL", "IL", "PA", "OH", "GA", "NC", "MI", "WA", "AZ", "MA", "CO", "MN"]
SENTINEL_SSNS = ["000000000", "111111111", "222222222", "123456789", "987654321"]


# ----------------------------------------------------------------- helpers
def digits(n, first="123456789"):
    return rnd.choice(first) + "".join(rnd.choice("0123456789") for _ in range(n - 1))

def rand_date(a, b):
    return a + timedelta(days=rnd.randint(0, (b - a).days))

def money(a, b):
    return round(rnd.uniform(a, b), 2)

def phone():
    return f"{rnd.randint(201, 989)}555{rnd.randint(0, 9999):04d}"      # fictional 555 numbers

def ssn():
    while True:
        s = digits(9, "12345678")                                         # never starts with 9
        if s not in SENTINEL_SSNS and s[3:5] != "00" and s[5:] != "0000":
            return s

def zip_code():
    z = f"{rnd.randint(10000, 99950)}"
    return z if rnd.random() < 0.7 else f"{z}-{rnd.randint(0, 9999):04d}"

def load_stamp():
    d = rnd.choice(LOAD_DATES)
    ts = datetime(d.year, d.month, d.day, rnd.randint(0, 23), rnd.randint(0, 59), rnd.randint(0, 59))
    return ts, d


# ----------------------------------------------------------------- normal rows
def make_employees(n=150):
    rows = []
    for i in range(n):
        given, family = fake.first_name(), fake.last_name()
        etype = rnd.choices(["FT", "PT", "CT"], [70, 15, 15])[0]
        hire = rand_date(date(2005, 1, 1), date(2025, 6, 30))
        term = rand_date(hire + timedelta(days=60), date(2026, 10, 31)) if rnd.random() < 0.15 else None
        ts, d = load_stamp()
        rows.append({
            "Emp_Id": f"{100000 + i:06d}",
            "Tax_Id": ssn(),
            "Full_Name": {"Given_Nm": given, "Family_Nm": family},
            "Dept_Cd": rnd.choice(["FIN", "HR", "IT", "OPS", "CLM", "UW"]),
            "Job_Grade": rnd.randint(1, 12),
            "Employment_Type_Cd": etype,
            "Hire_Dt": hire.isoformat(),
            "Term_Dt": term.isoformat() if term else None,
            "Salary_Amt": None if etype == "CT" else money(40000, 200000),
            "Contact": {"Work_Email": f"{given}.{family}@example.com".lower(), "Work_Phone": phone()},
            "Skills": rnd.sample(["SQL", "Python", "Spark", "Excel", "Underwriting", "Claims", "Negotiation"], rnd.randint(0, 4)),
            "Certifications": [{"Cert_Cd": c, "Expiry_Dt": rand_date(date(2025, 1, 1), date(2030, 12, 31))}
                               for c in rnd.sample(["CPCU", "AIC", "CFA", "PMP"], rnd.randint(0, 2))],
            "Manager_Emp_Id": None if i < 10 else f"{100000 + rnd.randint(0, min(i - 1, 40)):06d}",
            "Work_State_Cd": rnd.choice(STATES),
            "Load_Ts": ts, "Load_Dt": d,
        })
    return rows

def make_people(n=300):
    rows = []
    for i in range(n):
        first, last = fake.first_name(), fake.last_name()
        k = rnd.randint(1, 3)
        primary = rnd.randrange(k)
        ts, d = load_stamp()
        rows.append({
            "Person_Id": f"{10000000 + i:08d}",
            "Soc_Sec_num": ssn(),
            "Name": {"First_Name": first,
                     "Middle_Name": fake.first_name() if rnd.random() < 0.5 else None,
                     "Last_Name": last,
                     "Suffix_Cd": rnd.choice(["JR", "SR", "II", "III"]) if rnd.random() < 0.12 else None},
            "Birth_Dt": rand_date(date(1940, 1, 1), date(2005, 12, 31)).isoformat(),
            "Gender_Cd": rnd.choice(["M", "F", "U"]),
            "Marital_Status_Cd": rnd.choice(["S", "M", "D", "W", "U"]),
            "Emails": [f"{first}.{last}{j or ''}@example.org".lower() for j in range(rnd.randint(1, 2))],
            "Phones": [{"Phone_Type_Cd": rnd.choice(["HOME", "MOBILE", "WORK"]), "Phone_Num": phone(),
                        "Is_Primary": j == primary} for j in range(k)],
            "Preferences": {"lang": rnd.choice(["en", "es", "fr"]),
                            "contact_method": rnd.choice(["EMAIL", "PHONE", "MAIL"])},
            "Source_System_Cd": rnd.choice(["CRM", "WEB", "AGENT"]),
            "Load_Ts": ts, "Load_Dt": d,
        })
    return rows

def make_addresses(people):
    rows = []
    for i, p in enumerate(people):
        us = rnd.random() < 0.9
        start = rand_date(date(2015, 1, 1), date(2025, 12, 31))
        ts, d = load_stamp()
        rows.append({
            "Address_Id": f"A{20000000 + i:08d}",
            "Person_Id": p["Person_Id"],
            "Addr_Type_Cd": rnd.choice(["HOME", "MAIL", "WORK"]),
            "Address_Lines": [fake.street_address()] + ([fake.secondary_address()] if rnd.random() < 0.3 else []),
            "City_Nm": fake.city(),
            "State_Cd": rnd.choice(STATES) if us else None,
            "Zip_Cd": zip_code() if us else rnd.choice(["K1A 0B1", "M5V 3L9", "06600"]),
            "Country_Cd": "US" if us else rnd.choice(["CA", "MX"]),
            "Geo": {"Lat": round(rnd.uniform(25, 48), 5), "Lon": round(rnd.uniform(-124, -67), 5)},
            "Valid_From_Dt": start,
            "Valid_To_Dt": None if rnd.random() < 0.7 else rand_date(start, date(2026, 10, 31)),
            "Load_Ts": ts, "Load_Dt": d,
        })
    return rows

def make_policies(people, n=300):
    rows = []
    for i in range(n):
        holder = rnd.choice(people)["Person_Id"]
        status = rnd.choices(["ACTIVE", "LAPSED", "CANCELLED", "PENDING"], [60, 15, 15, 10])[0]
        start = rand_date(date(2020, 1, 1), date(2026, 6, 30))
        end = start + timedelta(days=365)
        covs = []
        for c in rnd.sample(["LIAB", "COLL", "COMP", "MED", "PROP"], rnd.randint(1, 3)):
            limit = float(rnd.choice([10000, 25000, 50000, 100000, 250000, 500000]))
            covs.append({"Coverage_Cd": c, "Limit_Amt": limit,
                         "Deductible_Amt": float(rnd.choice([0, 250, 500, 1000, 2500]))})
        insured = [holder] + ([rnd.choice(people)["Person_Id"]] if rnd.random() < 0.3 else [])
        ts, d = load_stamp()
        rows.append({
            "Policy_Num": f"P{digits(9)}",
            "Person_Id": holder,
            "Product_Cd": rnd.choice(["AUTO", "HOME", "LIFE", "TRVL"]),
            "Status_Cd": status,
            "Start_Dt": start, "End_Dt": end,
            "Premium_Amt": money(200, 5000),
            "Payment_Freq_Cd": rnd.choice(["M", "Q", "A"]),
            "Cancel_Dt": rand_date(start, end).isoformat() if status == "CANCELLED" else None,
            "Coverages": covs,
            "Insured_Person_Ids": insured,
            "Agent": None if rnd.random() < 0.3 else
                     {"Agent_Id": f"AG{rnd.randint(0, 99999):05d}",
                      "Agency_Cd": "".join(rnd.choice("ABCDEFGHJKLMNPRSTUVWXYZ") for _ in range(3))},
            "Load_Ts": ts, "Load_Dt": d,
        })
    return rows

def make_claims(policies, employees, n=300):
    adjusters = [e["Emp_Id"] for e in employees if e["Dept_Cd"] == "CLM"] or [employees[0]["Emp_Id"]]
    rows = []
    for i in range(n):
        p = rnd.choice(policies)
        loss = rand_date(p["Start_Dt"], min(p["End_Dt"], date(2026, 11, 30)))
        reported = loss + timedelta(days=rnd.randint(0, 30))
        status = rnd.choices(["OPEN", "CLOSED", "DENIED", "REOPENED"], [40, 40, 10, 10])[0]
        claim_amt = money(500, 50000)
        pays, remaining = [], claim_amt
        if status in ("OPEN", "CLOSED", "REOPENED"):
            for _ in range(rnd.randint(0, 3)):
                amt = round(rnd.uniform(50, max(60, remaining * 0.6)), 2)
                if amt >= remaining:
                    break
                remaining = round(remaining - amt, 2)
                pays.append({"Pay_Dt": reported + timedelta(days=rnd.randint(1, 60)), "Pay_Amt": amt,
                             "Payee_Type_Cd": rnd.choice(["CLAIMANT", "VENDOR", "PROVIDER"])})
        ts, d = load_stamp()
        rows.append({
            "Claim_Num": f"CL{30000000 + i:08d}",
            "Policy_Num": p["Policy_Num"],
            "Claim_Type_Cd": rnd.choice(["COLL", "THEFT", "FIRE", "WATER", "MED", "OTHER"]),
            "Status_Cd": status,
            "Loss_Dt": loss, "Reported_Dt": reported,
            "Closed_Dt": (reported + timedelta(days=rnd.randint(5, 90))).isoformat() if status == "CLOSED" else None,
            "Claim_Amt": claim_amt,
            "Paid_Amt": round(sum(x["Pay_Amt"] for x in pays), 2),
            "Loss_Location": {"City_Nm": fake.city(), "State_Cd": rnd.choice(STATES), "Zip_Cd": zip_code()},
            "Payments": pays,
            "Tags": rnd.sample(["FRAUD_REVIEW", "LITIGATION", "CAT_EVENT", "SUBROGATION"], rnd.choice([0, 0, 1, 2])),
            "Adjuster_Id": rnd.choice(adjusters),
            "Load_Ts": ts, "Load_Dt": d,
        })
    return rows


# ----------------------------------------------------------------- edge cases
def desc_of(table, path):
    m = catalog[(catalog["table"] == table) & (catalog["column"] == path)]
    return m["description"].iloc[0] if len(m) else ""

def codes_in(desc):
    m = re.search(r"one of ([A-Z0-9_ ]+)", desc)
    return m.group(1).split() if m else []

def dedupe(values):
    out, seen = [], set()
    for v in values:
        k = json.dumps(v, default=str, sort_keys=True)
        if k not in seen:
            seen.add(k)
            out.append(v)
    return out

def leaf_edges(dtype, desc, v):
    """Broken values for one simple field."""
    from pyspark.sql import types as T
    if isinstance(dtype, T.StringType):
        vals = [None, "", "   "]
        codes = codes_in(desc)
        if codes:
            vals += codes + [c.lower() for c in codes] + [" " + codes[0], codes[0] + " ", "ZZ"]
        elif "yyyy-MM-dd" in desc:
            vals += ["2025-02-30", "2024-13-01", "02/30/2025", "2025-2-3", "1899-12-31", "2099-01-01", "not a date"]
        elif isinstance(v, str) and v:
            vals += [" " + v, v + " ", v.lower(), v.upper(), v[:-1], v + "9", "#@!"]
            if v[0].isdigit():
                vals += ["A" + v[1:], "9" + v[1:], "0" * len(v)]
        if "SSN" in desc:
            vals += SENTINEL_SSNS + ["12345-678", "123-45-6789"]
        if "email" in desc.lower():
            vals += ["no-at-sign.example.org", "a@b", "@example.org", "user@other.net"]
        return dedupe(vals)
    if isinstance(dtype, T.DateType):
        vals = [None, date(1900, 1, 1), date(2099, 12, 31)]
        if v:
            vals += [v - timedelta(days=1), v + timedelta(days=1)]
        return dedupe(vals)
    if isinstance(dtype, T.TimestampType):
        return [None]
    if isinstance(dtype, T.BooleanType):
        return [None, True, False]
    if isinstance(dtype, (T.DecimalType, T.DoubleType, T.IntegerType, T.LongType)):
        is_int = isinstance(dtype, (T.IntegerType, T.LongType))
        vals = [None, 0, -1, 1, 0.01, -0.01, 99999999.99]
        m = re.search(r"(?:from|between) (-?\d+) (?:to|and) (-?\d+)", desc)
        if m:
            a, b = int(m.group(1)), int(m.group(2))
            vals += [a - 1, a, b, b + 1] if is_int else [a - 0.5, a, b, b + 0.5]
        if is_int:
            vals = [x for x in vals if x is None or float(x).is_integer()]
            vals = [int(x) if x is not None else None for x in vals if x is None or abs(x) < 2**31]
        if isinstance(dtype, T.DecimalType):
            limit = 10 ** (dtype.precision - dtype.scale) - 0.01
            vals = [x for x in vals if x is None or abs(x) <= limit]
        return dedupe(vals)
    return [None]

def value_edges(table, dtype, path, v):
    """Broken versions of a value of any type, including lists, records and maps."""
    from pyspark.sql import types as T
    if isinstance(dtype, T.ArrayType):
        out = [None, [], [None]]
        sample = v[0] if v else None
        if v:
            out.append([v[0], v[0]])                                     # duplicate element
        for e in value_edges(table, dtype.elementType, path, sample):
            if e is not None:
                out.append([e])                                          # only element is bad
                if v:
                    out.append(list(v) + [e])                            # good elements, then a bad one
        return dedupe(out)
    if isinstance(dtype, T.StructType):
        out = [None]
        if v:
            for f in dtype.fields:
                for e in value_edges(table, f.dataType, f"{path}.{f.name}", v.get(f.name)):
                    r = dict(v); r[f.name] = e
                    out.append(r)
        return dedupe(out)
    if isinstance(dtype, T.MapType):
        out = [None, {}]
        if v:
            for k in v:
                out += [{x: y for x, y in v.items() if x != k},           # key missing
                        {**v, k: None}, {**v, k: ""}, {**v, k: "zz"},
                        {**v, k: str(v[k]).upper()}, {**v, k: str(v[k]).lower()}]
            out.append({**v, "unknown_key": "x"})
        return dedupe(out)
    return leaf_edges(dtype, desc_of(table, path), v)

def describe(v):
    if v is None:
        return "NULL"
    if isinstance(v, str):
        return "'" + v + "'"
    return json.dumps(v, default=str)[:80]

def cross_field_edges(table, base, schema):
    """Rows that break rules relating two columns, read from the catalog descriptions."""
    out = []
    names = {f.name for f in schema.fields}
    for col in names:
        desc = desc_of(table, col)
        m = re.search(r"must not be before (\w+)", desc)
        if m and m.group(1) in names and base.get(m.group(1)):
            o = base[m.group(1)]
            out += [(col, o - timedelta(days=1), f"{col} one day before {m.group(1)}"),
                    (col, o, f"{col} equal to {m.group(1)}"),
                    (m.group(1), None, f"{m.group(1)} NULL while {col} is set")]
        m = re.search(r"must not be more than (\w+)", desc)
        if m and m.group(1) in names and base.get(m.group(1)) is not None:
            o = base[m.group(1)]
            out += [(col, round(o + 0.01, 2), f"{col} 0.01 more than {m.group(1)}"),
                    (col, o, f"{col} equal to {m.group(1)}")]
        m = re.search(r"required when (\w+) = (\w+)", desc)
        if m and m.group(1) in names:
            a, b = m.group(1), m.group(2)
            for val, why in [(None, "NULL"), ("", "blank"), ("   ", "spaces")]:
                out.append(({a: b, col: val}, None, f"{a} = {b} and {col} {why}"))
            other = next((c for c in codes_in(desc_of(table, a)) if c != b), "XX")
            out.append(({a: other, col: None}, None, f"{a} = {other} and {col} NULL (allowed)"))
            out.append(({a: b.lower(), col: None}, None, f"{a} = '{b.lower()}' and {col} NULL"))
        m = re.search(r"must differ from (\w+)", desc)
        if m and m.group(1) in names:
            out.append((col, base.get(m.group(1)), f"{col} equal to {m.group(1)}"))
    return out

def table_specific_edges(table, base):
    """A few business situations that generic mutations don't create."""
    out = []
    if table == "PERSON" and base["Phones"]:
        two = [dict(p, Is_Primary=True) for p in base["Phones"]] + [{"Phone_Type_Cd": "HOME", "Phone_Num": phone(), "Is_Primary": True}]
        none = [dict(p, Is_Primary=False) for p in base["Phones"]]
        out += [("Phones", two, "Phones: more than one primary"), ("Phones", none, "Phones: no primary phone")]
    if table == "CLAIM":
        out += [({"Paid_Amt": round(base["Paid_Amt"] + 1, 2)}, None, "Paid_Amt not equal to sum of Payments"),
                ({"Payments": [], "Paid_Amt": 100.0}, None, "Paid_Amt > 0 but no Payments"),
                ({"Status_Cd": "CLOSED", "Closed_Dt": "2025-02-30"}, None, "CLOSED with invalid Closed_Dt")]
        if base["Loss_Dt"]:
            out.append(("Payments", [{"Pay_Dt": base["Loss_Dt"] - timedelta(days=1), "Pay_Amt": 10.0,
                                      "Payee_Type_Cd": "VENDOR"}], "payment dated before Loss_Dt"))
    if table == "POLICY":
        out += [("Coverages", [{"Coverage_Cd": "LIAB", "Limit_Amt": 1000.0, "Deductible_Amt": 1000.01}],
                 "deductible more than limit"),
                ("Coverages", [{"Coverage_Cd": "LIAB", "Limit_Amt": 1000.0, "Deductible_Amt": 1000.0}],
                 "deductible equal to limit")]
    if table == "EMPLOYEE":
        out += [({"Employment_Type_Cd": "CT", "Salary_Amt": 50000.0}, None, "contractor with a salary"),
                ({"Employment_Type_Cd": "FT", "Salary_Amt": None}, None, "full-time with NULL salary"),
                ("Skills", ["SQL", "SQL"], "duplicate skill"),
                ({"Hire_Dt": "2020-05-01", "Term_Dt": "2019-01-01"}, None, "Term_Dt before Hire_Dt")]
    return out

def add_edges(table, rows, schema):
    out = []
    skip = {"row_id", "Load_Ts", "Load_Dt", "_edge"}
    for f in schema.fields:
        if f.name in skip:
            continue
        base = rows[rnd.randrange(len(rows))]
        for e in value_edges(table, f.dataType, f.name, base.get(f.name)):
            r = copy.deepcopy(rows[rnd.randrange(len(rows))])
            r[f.name] = e
            r["_edge"] = f"{f.name} = {describe(e)}"
            out.append(r)
    extra = []
    for _ in range(3):                                                   # 3 different base rows
        base = rows[rnd.randrange(len(rows))]
        extra += cross_field_edges(table, base, schema) + table_specific_edges(table, base)
        for target, val, why in extra:
            r = copy.deepcopy(base)
            if isinstance(target, dict):
                r.update(target)
            else:
                r[target] = val
            r["_edge"] = why
            out.append(r)
        extra = []
    return out


# ----------------------------------------------------------------- writing
def to_json(o):
    if isinstance(o, (date, datetime)):
        return o.isoformat()
    raise TypeError(type(o))

def main():
    spark = get_spark()
    from pyspark.sql import functions as F
    from pyspark.sql.types import StructType
    os.makedirs(DATA_DIR, exist_ok=True)
    if os.path.isdir(LAKE_DIR):
        shutil.rmtree(LAKE_DIR)

    employees = make_employees()
    people = make_people()
    data = {"EMPLOYEE": employees, "PERSON": people, "ADDRESS": make_addresses(people)}
    data["POLICY"] = make_policies(people)
    data["CLAIM"] = make_claims(data["POLICY"], employees)

    print(f"{'table':<10}{'normal':>8}{'edge':>8}{'total':>8}")
    for t in tables():
        schema = StructType.fromDDL(schema_ddl(t))
        normal = data[t]
        for r in normal:
            r["_edge"] = None
        edges = add_edges(t, normal, schema)
        rows = normal + edges
        for i, r in enumerate(rows, start=1):
            r["row_id"] = i
        path = os.path.join(DATA_DIR, f"{t}.jsonl")
        with open(path, "w") as f:
            for r in rows:
                f.write(json.dumps({k: r.get(k) for k in schema.fieldNames()}, default=to_json) + "\n")
        df = spark.read.schema(schema).option("mode", "FAILFAST").json(path)
        df.write.mode("overwrite").partitionBy("Load_Dt").parquet(os.path.join(LAKE_DIR, t))
        print(f"{t:<10}{len(normal):>8}{len(edges):>8}{len(rows):>8}")
    print(f"\nReadable copies: {DATA_DIR}\nParquet lake:    {LAKE_DIR}")

if __name__ == "__main__":
    main()
