# Databricks notebook source
# MAGIC %md
# MAGIC # Urban Air Quality Intelligence
# MAGIC
# MAGIC ## Silver Layer - Data Cleaning and Transformation
# MAGIC
# MAGIC **Course:** MADSC102 - Unlocking the Power of Big Data
# MAGIC
# MAGIC **Platform:** Databricks
# MAGIC
# MAGIC **Objective:**
# MAGIC
# MAGIC Transform the raw Bronze dataset into a structured,
# MAGIC cleaned and validated dataset using PySpark.
# MAGIC
# MAGIC The Silver layer focuses on data type conversion,
# MAGIC missing value assessment, data quality validation
# MAGIC and identification of unusual air quality observations.

# COMMAND ----------

from pyspark.sql import functions as F

# COMMAND ----------

df_silver = spark.table(
    "workspace.urban_air_quality.bronze_air_quality"
)

display(df_silver.limit(10))

# COMMAND ----------

print("Total records:", df_silver.count())
print("Total columns:", len(df_silver.columns))

df_silver.printSchema()

# COMMAND ----------

df_silver = df_silver.toDF(
    *[c.lower().replace(".", "_")
      for c in df_silver.columns]
)

print(df_silver.columns)

# COMMAND ----------

numeric_columns = [
    "pm2_5", "pm10", "no", "no2",
    "nox", "nh3", "co", "so2",
    "o3", "benzene", "toluene",
    "xylene", "aqi"
]

df_before_cast = df_silver

for column in numeric_columns:
    df_silver = df_silver.withColumn(
        column,
        F.expr(f"try_cast(`{column}` AS DOUBLE)")
    )

df_silver = df_silver.withColumn(
    "datetime",
    F.expr("try_cast(datetime AS TIMESTAMP)")
)

df_silver.printSchema()

# COMMAND ----------

display(df_silver.limit(10))

print("Total records:", df_silver.count())
print("Total columns:", len(df_silver.columns))

# COMMAND ----------

missing_summary = df_silver.select([
    F.count(
        F.when(F.col(c).isNull(), 1)
    ).alias(c)
    for c in df_silver.columns
])

display(missing_summary)

# COMMAND ----------

total_rows = df_silver.count()

missing_percentage = df_silver.select([
    F.round(
        F.count(F.when(F.col(c).isNull(), 1))
        / total_rows * 100, 2
    ).alias(c)
    for c in df_silver.columns
])

display(missing_percentage)

# COMMAND ----------

columns_to_check = numeric_columns + ["datetime"]

conversion_check = df_before_cast.agg(*[
    F.count(
        F.when(
            F.col(c).isNotNull() &
            F.expr(
                f"try_cast(`{c}` AS "
                f"{'TIMESTAMP' if c == 'datetime' else 'DOUBLE'})"
            ).isNull(),
            1
        )
    ).alias(c)
    for c in columns_to_check
])

display(conversion_check)

# COMMAND ----------

invalid_values = df_silver.select([
    F.count(
        F.when(
            (F.col(c) < 0) |
            F.isnan(F.col(c)) |
            (F.abs(F.col(c)) == float("inf")),
            1
        )
    ).alias(c)
    for c in numeric_columns
])

display(invalid_values)

# COMMAND ----------

display(
    df_silver.agg(
        F.min("datetime").alias("first_observation"),
        F.max("datetime").alias("last_observation"),
        F.countDistinct("city").alias("total_cities"),
        F.count("*").alias("total_records")
    )
)

# COMMAND ----------

display(
    df_silver.select(numeric_columns).describe()
)

# COMMAND ----------

display(
    df_silver.agg(
        F.count("aqi").alias("valid_aqi_records"),
        F.min("aqi").alias("minimum_aqi"),
        F.max("aqi").alias("maximum_aqi"),
        F.round(F.avg("aqi"), 2).alias("average_aqi"),
        F.percentile_approx("aqi", 0.50).alias("median_aqi"),
        F.percentile_approx("aqi", 0.90).alias("p90_aqi"),
        F.percentile_approx("aqi", 0.95).alias("p95_aqi"),
        F.percentile_approx("aqi", 0.99).alias("p99_aqi")
    )
)

# COMMAND ----------

display(
    df_silver.select(
        "city",
        "datetime",
        "aqi",
        "aqi_bucket",
        "pm2_5",
        "pm10"
    )
    .orderBy(F.desc("aqi"))
    .limit(20)
)

# COMMAND ----------

print("===== DATA QUALITY REPORT =====")

print("\n1. DATA TYPE CONVERSION FAILURES")
conversion_check.show(truncate=False)

print("\n2. INVALID NUMERICAL MEASUREMENTS")
invalid_values.show(truncate=False)

print("\n3. DATASET COVERAGE")
df_silver.agg(
    F.min("datetime").alias("first_observation"),
    F.max("datetime").alias("last_observation"),
    F.countDistinct("city").alias("total_cities"),
    F.count("*").alias("total_records")
).show(truncate=False)

print("\n4. AQI STATISTICAL SUMMARY")
df_silver.agg(
    F.count("aqi").alias("available_aqi"),
    F.min("aqi").alias("minimum"),
    F.max("aqi").alias("maximum"),
    F.round(F.avg("aqi"), 2).alias("mean"),
    F.percentile_approx("aqi", 0.50).alias("median"),
    F.percentile_approx("aqi", 0.90).alias("p90"),
    F.percentile_approx("aqi", 0.95).alias("p95"),
    F.percentile_approx("aqi", 0.99).alias("p99")
).show(truncate=False)

print("\n5. HIGHEST AQI OBSERVATIONS")
df_silver.select(
    "city",
    "datetime",
    "aqi",
    "aqi_bucket",
    "pm2_5",
    "pm10"
).orderBy(
    F.desc("aqi")
).limit(10).show(truncate=False)

# COMMAND ----------

df_silver = df_silver.withColumn(
    "city",
    F.trim(F.col("city"))
).withColumn(
    "aqi_bucket",
    F.trim(F.col("aqi_bucket"))
)

print("Text standardisation completed.")

# COMMAND ----------

df_silver = df_silver.withColumn(
    "aqi_quality_flag",
    F.when(
        F.col("aqi").isNull(), "Missing"
    ).when(
        F.col("aqi") > 500, "Extreme"
    ).otherwise("Normal")
)

display(df_silver.limit(10))

# COMMAND ----------

df_silver.groupBy(
    "aqi_quality_flag"
).count().orderBy(
    F.desc("count")
).show(truncate=False)

# COMMAND ----------

df_silver.groupBy(
    "aqi_bucket"
).count().orderBy(
    F.desc("count")
).show(truncate=False)

# COMMAND ----------

df_silver.agg(
    F.round(
        F.avg("aqi"), 2
    ).alias("average_aqi_all"),

    F.round(
        F.avg(
            F.when(
                F.col("aqi_quality_flag") == "Normal",
                F.col("aqi")
            )
        ), 2
    ).alias("average_aqi_without_extremes"),

    F.percentile_approx(
        "aqi", 0.50
    ).alias("median_aqi")

).show(truncate=False)

# COMMAND ----------

print("===== FINAL SILVER VALIDATION =====")

print("Total records:", df_silver.count())

print("Total columns:", len(df_silver.columns))

print(
    "Total cities:",
    df_silver.select("city").distinct().count()
)

print(
    "Missing or blank cities:",
    df_silver.filter(
        F.col("city").isNull() |
        (F.col("city") == "")
    ).count()
)

print(
    "Missing timestamps:",
    df_silver.filter(
        F.col("datetime").isNull()
    ).count()
)

print(
    "Duplicate city-timestamp groups:",
    df_silver.groupBy("city", "datetime")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

df_silver.printSchema()

# COMMAND ----------

silver_table = (
    "workspace.urban_air_quality.silver_air_quality"
)

df_silver.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(silver_table)

print("Silver Delta table created successfully.")

# COMMAND ----------

silver_verified = spark.table(
    "workspace.urban_air_quality.silver_air_quality"
)

print("Saved Silver records:", silver_verified.count())

print("Saved Silver columns:", len(silver_verified.columns))

silver_verified.printSchema()

display(silver_verified.limit(10))

# COMMAND ----------

spark.sql("""
    DESCRIBE DETAIL
    workspace.urban_air_quality.silver_air_quality
""").select(
    "format",
    "name",
    "numFiles",
    "sizeInBytes"
).show(truncate=False)

# COMMAND ----------

spark.sql("""
    SHOW TABLES IN workspace.urban_air_quality
""").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver Layer - Data Cleaning Summary
# MAGIC
# MAGIC The Bronze dataset was successfully transformed using
# MAGIC PySpark to prepare it for analytical processing.
# MAGIC
# MAGIC ### Data Cleaning Activities
# MAGIC
# MAGIC - Standardised column names.
# MAGIC - Standardised textual values.
# MAGIC - Converted pollutant measurements into double data types.
# MAGIC - Converted datetime values into timestamps.
# MAGIC - Assessed missing values across all variables.
# MAGIC - Validated numerical measurements.
# MAGIC - Investigated duplicate city-timestamp groups.
# MAGIC - Identified unusually high AQI observations.
# MAGIC - Introduced an AQI data quality flag.
# MAGIC - Conducted sensitivity analysis.
# MAGIC
# MAGIC ### Data Quality Findings
# MAGIC
# MAGIC - Total observations: 707,875.
# MAGIC - Total cities: 26.
# MAGIC - Available AQI observations: 578,795.
# MAGIC - Missing AQI observations: 129,080.
# MAGIC - Data type conversion failures: 0.
# MAGIC - Invalid numerical measurements detected: 0.
# MAGIC - Average AQI before extreme-value filtering: 166.41.
# MAGIC - Median AQI: 116.
# MAGIC - Maximum AQI: 3,133.
# MAGIC
# MAGIC ### Methodological Decisions
# MAGIC
# MAGIC Missing measurements were preserved to avoid introducing
# MAGIC artificial environmental observations.
# MAGIC
# MAGIC AQI measurements exceeding 500 were flagged as extreme
# MAGIC rather than automatically removed.
# MAGIC
# MAGIC The original observations were retained to support
# MAGIC transparent and reproducible analysis.
# MAGIC
# MAGIC The cleaned dataset was stored as a Delta table for
# MAGIC subsequent SQL and PySpark analytical processing.

# COMMAND ----------

