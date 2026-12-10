# Databricks notebook source
# MAGIC %md
# MAGIC # Urban Air Quality Intelligence
# MAGIC
# MAGIC ## Bronze Layer - Data Ingestion
# MAGIC
# MAGIC **Course:** MADSC102 - Unlocking the Power of Big Data
# MAGIC
# MAGIC **Platform:** Databricks
# MAGIC
# MAGIC **Data Source:** Kaggle - Air Quality Data in India
# MAGIC
# MAGIC **Objective:**
# MAGIC
# MAGIC To ingest historical hourly air quality data into
# MAGIC Databricks, inspect its structure and preserve
# MAGIC the raw dataset for subsequent processing.

# COMMAND ----------

file_path = "/Volumes/workspace/urban_air_quality/raw_data/city_hour.csv"

print(file_path)

# COMMAND ----------

display(dbutils.fs.ls(
    "/Volumes/workspace/urban_air_quality/raw_data/"
))

# COMMAND ----------

df_bronze = spark.read \
    .option("header", "true") \
    .option("inferSchema", "false") \
    .csv(file_path)

display(df_bronze.limit(10))

# COMMAND ----------

print("Total records:", df_bronze.count())
print("Total columns:", len(df_bronze.columns))

# COMMAND ----------

df_bronze.printSchema()

# COMMAND ----------

from pyspark.sql import functions as F

# COMMAND ----------

total_records = df_bronze.count()

unique_records = df_bronze.distinct().count()

duplicate_records = total_records - unique_records

print("Original records:", total_records)
print("Unique records:", unique_records)
print("Duplicate records:", duplicate_records)

# COMMAND ----------

print("Total unique cities:",
      df_bronze.select("City").distinct().count())

display(
    df_bronze.groupBy("City")
    .count()
    .orderBy(F.desc("count"))
)

# COMMAND ----------

missing_values = df_bronze.select([
    F.sum(
        F.when(
            F.col(f"`{c}`").isNull() |
            (F.trim(F.col(f"`{c}`")) == ""),
            1
        ).otherwise(0)
    ).alias(c)
    for c in df_bronze.columns
])

display(missing_values)

# COMMAND ----------

bronze_table = "workspace.urban_air_quality.bronze_air_quality"

df_bronze.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(bronze_table)

print("Bronze Delta table created successfully.")

# COMMAND ----------

duplicate_keys = (
    df_bronze.groupBy("City", "Datetime")
    .count()
    .filter(F.col("count") > 1)
)

print("Duplicate city-timestamp groups:",
      duplicate_keys.count())

display(duplicate_keys)

# COMMAND ----------

display(spark.sql("""
    SHOW TABLES IN workspace.urban_air_quality
"""))

# COMMAND ----------

bronze_verified = spark.table(
    "workspace.urban_air_quality.bronze_air_quality"
)

print("Saved Bronze records:", bronze_verified.count())
print("Saved Bronze columns:", len(bronze_verified.columns))

display(bronze_verified.limit(10))

# COMMAND ----------

display(spark.sql("""
    DESCRIBE DETAIL
    workspace.urban_air_quality.bronze_air_quality
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze Layer - Ingestion Summary
# MAGIC
# MAGIC The historical hourly air quality dataset was successfully
# MAGIC ingested into Databricks using PySpark.
# MAGIC
# MAGIC ### Key Findings
# MAGIC
# MAGIC - Total source records: 707,875
# MAGIC - Total saved records: 707,875
# MAGIC - Total columns: 16
# MAGIC - Duplicate city-timestamp groups: 0
# MAGIC - Data retention: 100%
# MAGIC - Storage format: Delta
# MAGIC
# MAGIC The original data values have been preserved for subsequent
# MAGIC cleaning, transformation and analytical processing.
# MAGIC
# MAGIC The Bronze table provides the foundation for the Silver layer.

# COMMAND ----------

