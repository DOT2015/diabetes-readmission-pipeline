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

def clean(df):
    df = df.drop(*DROP_COLS)
    for c in UNKNOWN_COLS:
        df = df.withColumn(c, F.when(F.col(c) == "?", "Unknown").otherwise(F.col(c)))
    for c in NOT_MEASURED_COLS:
        df = df.withColumn(c, F.when(F.col(c) == "None", "Not_Measured").otherwise(F.col(c)))
    for c in NUMERIC_COLS:
        df = df.withColumn(c, F.col(c).cast("int"))
    return df

# COMMAND ----------

from delta.tables import DeltaTable

source = clean(spark.table(BRONZE_TABLE))
target = DeltaTable.forName(spark, SILVER_TABLE)

# Only update a row when a data column actually changed.
# Skip _ columns: _ingested_at changes on every Bronze rebuild.
data_cols = [c for c in source.columns if not c.startswith("_")]
changed = " OR ".join(f"NOT (s.`{c}` <=> t.`{c}`)" for c in data_cols)

(
    target.alias("t")
    .merge(source.alias("s"), "s.encounter_id = t.encounter_id")
    .whenMatchedUpdateAll(condition=changed)
    .whenNotMatchedInsertAll()
    .execute()
)
print("Merge finished")

# COMMAND ----------

display(DeltaTable.forName(spark, SILVER_TABLE).history(1).select("operationMetrics"))
print("Silver rows:", spark.table(SILVER_TABLE).count())

# COMMAND ----------

spark.sql(f"CREATE OR REPLACE TABLE workspace.default.silver_merge_test AS SELECT * FROM {SILVER_TABLE}")
print("Test copy created")

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import functions as F

TEST_TABLE = "workspace.default.silver_merge_test"

base = clean(spark.table(BRONZE_TABLE))
id_update, id_insert = [r[0] for r in base.select("encounter_id").limit(2).collect()]

# Remove one row from the copy, so the merge has to insert it back
spark.sql(f"DELETE FROM {TEST_TABLE} WHERE encounter_id = '{id_insert}'")

# Change one value in the source, so the merge has to update it
source_test = base.withColumn(
    "time_in_hospital",
    F.when(F.col("encounter_id") == id_update, F.col("time_in_hospital") + 1)
     .otherwise(F.col("time_in_hospital")),
)

data_cols = [c for c in source_test.columns if not c.startswith("_")]
changed = " OR ".join(f"NOT (s.`{c}` <=> t.`{c}`)" for c in data_cols)

(
    DeltaTable.forName(spark, TEST_TABLE).alias("t")
    .merge(source_test.alias("s"), "s.encounter_id = t.encounter_id")
    .whenMatchedUpdateAll(condition=changed)
    .whenNotMatchedInsertAll()
    .execute()
)
print("Test merge finished")

# COMMAND ----------

h = DeltaTable.forName(spark, TEST_TABLE).history(1).select(
    F.col("operationMetrics")["numTargetRowsUpdated"].alias("updated"),
    F.col("operationMetrics")["numTargetRowsInserted"].alias("inserted"),
)
display(h)
print("Test table rows:", spark.table(TEST_TABLE).count())

# COMMAND ----------

spark.sql("DROP TABLE workspace.default.silver_merge_test")
print("Test table dropped")