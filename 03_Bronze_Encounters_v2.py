# Databricks notebook source
RAW_PATH = "/Volumes/workspace/healthcare/raw_files/diabetic_data.csv"
BRONZE_TABLE = "workspace.default.bronze_encounters_v2"

# COMMAND ----------

from pyspark.sql import functions as F

raw_df = (
    spark.read
    .option("header", True)
    .option("inferSchema", False)  # keep everything as string in Bronze
    .csv(RAW_PATH)
)

bronze_df = (
    raw_df
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.col("_metadata.file_path"))
)

(
    bronze_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(BRONZE_TABLE)
)

print("Rows written:", spark.table(BRONZE_TABLE).count())

# COMMAND ----------

display(spark.table(BRONZE_TABLE).limit(5))
spark.table(BRONZE_TABLE).printSchema()

# COMMAND ----------

from pyspark.sql import functions as F

bronze = spark.table(BRONZE_TABLE)
print("Total rows:", bronze.count())

# Count '?' markers per data column (skip our _ columns)
missing_counts = bronze.select([
    F.sum(F.when(F.col(c) == "?", 1).otherwise(0)).alias(c)
    for c in bronze.columns if not c.startswith("_")
])
display(missing_counts)

# Encounter IDs should be unique; duplicates mean repeated records
print("Distinct encounter_id:", bronze.select("encounter_id").distinct().count())

# COMMAND ----------

from pyspark.sql import functions as F

bronze = spark.table(BRONZE_TABLE)

# Count the string "None" per data column (UCI uses it for some test results)
none_counts = bronze.select([
    F.sum(F.when(F.col(c) == "None", 1).otherwise(0)).alias(c)
    for c in bronze.columns if not c.startswith("_")
])
display(none_counts)

# Re-run the uniqueness check and print it clearly
print("Distinct encounter_id:", bronze.select("encounter_id").distinct().count())

# COMMAND ----------

from pyspark.sql import functions as F

bronze = spark.table(BRONZE_TABLE)
none_total = sum(
    bronze.filter(F.col(c) == "None").count()
    for c in bronze.columns if not c.startswith("_")
)
print("Total 'None' cells:", none_total)

# COMMAND ----------

from pyspark.sql import functions as F

bronze = spark.table(BRONZE_TABLE)
data_cols = [c for c in bronze.columns if not c.startswith("_")]

none_by_col = [
    (c, bronze.filter(F.col(c) == "None").count()) for c in data_cols
]
rows = sorted([r for r in none_by_col if r[1] > 0], key=lambda r: -r[1])
display(spark.createDataFrame(rows, ["column", "none_count"]))
