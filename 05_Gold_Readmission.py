# Databricks notebook source
from pyspark.sql import functions as F

SILVER_TABLE = "workspace.default.silver_encounters_v2"
GOLD_TABLE = "workspace.default.gold_readmission_by_age_v2"

silver = spark.table(SILVER_TABLE)

gold = (
    silver.groupBy("age")
    .agg(
        F.count("*").alias("encounters"),
        F.sum(F.when(F.col("readmitted") == "<30", 1).otherwise(0)).alias("readmitted_30d"),
    )
    .withColumn("readmission_30d_rate", F.round(F.col("readmitted_30d") / F.col("encounters"), 4))
    .orderBy("age")
)

gold.write.format("delta").mode("overwrite").saveAsTable(GOLD_TABLE)
display(spark.table(GOLD_TABLE))

# COMMAND ----------

from pyspark.sql import functions as F

SILVER_TABLE = "workspace.default.silver_encounters_v2"
GOLD_TABLE = "workspace.default.gold_readmission_by_prior_inpatient_v2"

silver = spark.table(SILVER_TABLE)

gold = (
    silver
    .withColumn(
        "prior_inpatient_group",
        F.when(F.col("number_inpatient") >= 3, "3+")
         .otherwise(F.col("number_inpatient").cast("string")),
    )
    .groupBy("prior_inpatient_group")
    .agg(
        F.count("*").alias("encounters"),
        F.sum(F.when(F.col("readmitted") == "<30", 1).otherwise(0)).alias("readmitted_30d"),
    )
    .withColumn("readmission_30d_rate", F.round(F.col("readmitted_30d") / F.col("encounters"), 4))
    .orderBy("prior_inpatient_group")
)

gold.write.format("delta").mode("overwrite").saveAsTable(GOLD_TABLE)
display(spark.table(GOLD_TABLE))