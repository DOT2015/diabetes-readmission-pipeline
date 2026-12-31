# Databricks notebook source
from pyspark.sql import functions as F

BRONZE_TABLE = "workspace.default.bronze_encounters_v2"
SILVER_TABLE = "workspace.default.silver_encounters_v2"

DROP_COLS = ["weight"]
UNKNOWN_COLS = ["race", "payer_code", "medical_specialty", "diag_1", "diag_2", "diag_3"]
NOT_MEASURED_COLS = ["max_glu_serum", "A1Cresult"]
NUMERIC_COLS = [
    "time_in_hospital", "num_lab_procedures", "num_procedures", "num_medications",
    "number_outpatient", "number_emergency", "number_inpatient", "number_diagnoses",
]

# COMMAND ----------

bronze = spark.table(BRONZE_TABLE)

silver = bronze.drop(*DROP_COLS)

for c in UNKNOWN_COLS:
    silver = silver.withColumn(c, F.when(F.col(c) == "?", "Unknown").otherwise(F.col(c)))

for c in NOT_MEASURED_COLS:
    silver = silver.withColumn(c, F.when(F.col(c) == "None", "Not_Measured").otherwise(F.col(c)))

for c in NUMERIC_COLS:
    silver = silver.withColumn(c, F.col(c).cast("int"))

# COMMAND ----------

# 1. No rows lost
assert silver.count() == bronze.count(), "Row count changed"

# 2. No '?' or 'None' left in the columns we cleaned
leftover = {
    c: silver.filter(F.col(c).isin("?", "None")).count()
    for c in UNKNOWN_COLS + NOT_MEASURED_COLS
}
print("Leftover markers:", leftover)

# 3. Numeric casts produced no nulls (a null here means a failed conversion)
cast_nulls = silver.select([
    F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c) for c in NUMERIC_COLS
])
display(cast_nulls)

# COMMAND ----------

(
    silver.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(SILVER_TABLE)
)

print("Silver rows:", spark.table(SILVER_TABLE).count())

# COMMAND ----------

from pyspark.sql import functions as F
silver = spark.table(SILVER_TABLE)
display(silver.select([
    F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c)
    for c in ["number_inpatient", "number_diagnoses", "number_outpatient", "number_emergency"]
]))