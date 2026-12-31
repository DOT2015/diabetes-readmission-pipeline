# Databricks notebook source
from pyspark.sql import functions as F

SILVER_TABLE = "workspace.default.silver_encounters_v2"
GOLD_AGE = "workspace.default.gold_readmission_by_age_v2"
GOLD_PRIOR = "workspace.default.gold_readmission_by_prior_inpatient_v2"

UNKNOWN_COLS = ["race", "payer_code", "medical_specialty", "diag_1", "diag_2", "diag_3"]
NOT_MEASURED_COLS = ["max_glu_serum", "A1Cresult"]
NUMERIC_COLS = [
    "time_in_hospital", "num_lab_procedures", "num_procedures", "num_medications",
    "number_outpatient", "number_emergency", "number_inpatient", "number_diagnoses",
]

silver = spark.table(SILVER_TABLE)
results = []

def check(name, passed, detail=""):
    results.append((name, "PASS" if passed else "FAIL", detail))

# 1. Row count and uniqueness
n = silver.count()
check("row count is 101766", n == 101766, f"got {n}")
distinct_ids = silver.select("encounter_id").distinct().count()
check("encounter_id is unique", distinct_ids == n, f"{distinct_ids} distinct of {n}")

# 2. Dropped column is gone
check("weight column dropped", "weight" not in silver.columns)

# 3. No raw markers left
for c in UNKNOWN_COLS + NOT_MEASURED_COLS:
    bad = silver.filter(F.col(c).isin("?", "None")).count()
    check(f"no raw markers in {c}", bad == 0, f"{bad} left")

# 4. Numeric columns: integer type and no nulls
types = dict(silver.dtypes)
for c in NUMERIC_COLS:
    check(f"{c} is integer type", types.get(c) in ("int", "bigint"), types.get(c))
nulls = silver.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in NUMERIC_COLS]).first()
for c in NUMERIC_COLS:
    check(f"no nulls in {c}", nulls[c] == 0, f"{nulls[c]} nulls")

# 5. Gold tables reconcile with Silver
age_total = spark.table(GOLD_AGE).agg(F.sum("encounters")).first()[0]
prior_total = spark.table(GOLD_PRIOR).agg(F.sum("encounters")).first()[0]
check("gold age encounters match silver", age_total == n, f"{age_total} vs {n}")
check("gold prior-inpatient encounters match silver", prior_total == n, f"{prior_total} vs {n}")

display(spark.createDataFrame(results, ["check", "result", "detail"]))

failed = [r for r in results if r[1] == "FAIL"]
assert not failed, f"{len(failed)} check(s) failed: {failed}"
print("All Silver tests passed")