# Databricks notebook source
# MAGIC %md
# MAGIC # Urban Air Quality Intelligence
# MAGIC
# MAGIC ## Gold Layer - Analytical Processing
# MAGIC
# MAGIC **Course:** MADSC102 - Unlocking the Power of Big Data
# MAGIC
# MAGIC **Platform:** Databricks
# MAGIC
# MAGIC ### Objective
# MAGIC
# MAGIC Transform the cleaned Silver dataset into meaningful
# MAGIC analytical information for environmental intelligence
# MAGIC and data-driven decision-making.
# MAGIC
# MAGIC ### Analytical Focus
# MAGIC
# MAGIC - City-level air quality performance.
# MAGIC - Historical monthly air quality trends.
# MAGIC - Severe pollution frequency.
# MAGIC - AQI data availability.
# MAGIC - Extreme-value sensitivity analysis.
# MAGIC - Pollutant correlation analysis.

# COMMAND ----------

from pyspark.sql import functions as F

# COMMAND ----------

df_gold = spark.table(
    "workspace.urban_air_quality.silver_air_quality"
)

print("Total records:", df_gold.count())
print("Total columns:", len(df_gold.columns))

display(df_gold.limit(10))

# COMMAND ----------

city_summary = df_gold.groupBy("city").agg(

    F.count("*").alias("total_observations"),

    F.count("aqi").alias("aqi_observations"),

    F.round(
        F.avg("aqi"), 2
    ).alias("average_aqi"),

    F.percentile_approx(
        "aqi", 0.50
    ).alias("median_aqi"),

    F.round(
        F.avg(
            F.when(
                F.col("aqi_quality_flag") == "Normal",
                F.col("aqi")
            )
        ), 2
    ).alias("average_aqi_without_extremes"),

    F.max("aqi").alias("maximum_aqi"),

    F.sum(
        F.when(
            F.col("aqi_bucket") == "Severe", 1
        ).otherwise(0)
    ).alias("severe_observations"),

    F.sum(
        F.when(
            F.col("aqi_quality_flag") == "Extreme", 1
        ).otherwise(0)
    ).alias("extreme_observations")

)

display(
    city_summary.orderBy(F.desc("average_aqi"))
)

# COMMAND ----------

city_summary = city_summary.withColumn(

    "aqi_availability_pct",

    F.round(
        F.col("aqi_observations") /
        F.col("total_observations") * 100,
        2
    )

).withColumn(

    "severe_pollution_pct",

    F.round(
        F.expr(
            "try_divide(severe_observations, aqi_observations)"
        ) * 100,
        2
    )

).withColumn(

    "extreme_aqi_pct",

    F.round(
        F.expr(
            "try_divide(extreme_observations, aqi_observations)"
        ) * 100,
        2
    )

)

city_summary.orderBy(
    F.desc("average_aqi")
).show(26, truncate=False)

# COMMAND ----------

display(
    city_summary.select(
        "city",
        "average_aqi",
        "median_aqi",
        "average_aqi_without_extremes",
        "aqi_availability_pct"
    )
    .orderBy(F.desc("average_aqi"))
    .limit(10)
)

# COMMAND ----------

monthly_summary = df_gold.withColumn(

    "month",
    F.date_trunc("month", F.col("datetime"))

).groupBy(

    "city",
    "month"

).agg(

    F.count("*").alias("total_observations"),

    F.count("aqi").alias("aqi_observations"),

    F.round(
        F.avg("aqi"), 2
    ).alias("average_aqi"),

    F.round(
        F.avg(
            F.when(
                F.col("aqi_quality_flag") == "Normal",
                F.col("aqi")
            )
        ), 2
    ).alias("average_aqi_without_extremes"),

    F.sum(
        F.when(
            F.col("aqi_quality_flag") == "Extreme", 1
        ).otherwise(0)
    ).alias("extreme_observations"),

    F.sum(
        F.when(
            F.col("aqi_bucket") == "Severe", 1
        ).otherwise(0)
    ).alias("severe_observations")

)

display(
    monthly_summary.orderBy("city", "month")
)

# COMMAND ----------

monthly_summary = monthly_summary.withColumn(

    "aqi_availability_pct",

    F.round(
        F.col("aqi_observations") /
        F.col("total_observations") * 100,
        2
    )

).withColumn(

    "severe_pollution_pct",

    F.round(
        F.expr(
            "try_divide(severe_observations, aqi_observations)"
        ) * 100,
        2
    )

)

display(
    monthly_summary.orderBy("city", "month")
)

# COMMAND ----------

print("===== GOLD LAYER VALIDATION =====")

print("City summary records:", city_summary.count())
print("City summary columns:", len(city_summary.columns))

print("Monthly summary records:", monthly_summary.count())
print("Monthly summary columns:", len(monthly_summary.columns))

print("\nCITY SUMMARY RECONCILIATION")

city_summary.agg(
    F.sum("total_observations").alias("total_records"),
    F.sum("aqi_observations").alias("available_aqi"),
    F.sum("extreme_observations").alias("extreme_aqi"),
    F.sum("severe_observations").alias("severe_aqi")
).show(truncate=False)

print("\nMONTHLY SUMMARY RECONCILIATION")

monthly_summary.agg(
    F.sum("total_observations").alias("total_records"),
    F.sum("aqi_observations").alias("available_aqi"),
    F.sum("extreme_observations").alias("extreme_aqi"),
    F.sum("severe_observations").alias("severe_aqi")
).show(truncate=False)

# COMMAND ----------

city_summary.select(
    "city",
    "aqi_observations",
    "severe_observations",
    "severe_pollution_pct"
).orderBy(
    F.desc("severe_pollution_pct")
).show(10, truncate=False)

# COMMAND ----------

pollutants = [
    "pm2_5", "pm10", "no", "no2",
    "nox", "nh3", "co", "so2",
    "o3", "benzene", "toluene", "xylene"
]

correlation_summary = df_gold.agg(*[
    F.round(
        F.corr(p, "aqi"), 4
    ).alias(p)
    for p in pollutants
])

correlation_summary.show(truncate=False)

# COMMAND ----------

df_gold.agg(*[
    F.count(
        F.when(
            F.col(p).isNotNull() &
            F.col("aqi").isNotNull(),
            1
        )
    ).alias(p)
    for p in pollutants
]).show(truncate=False)

# COMMAND ----------

city_summary.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(
        "workspace.urban_air_quality.gold_city_summary"
    )

print("Gold city summary saved successfully.")

# COMMAND ----------

monthly_summary.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(
        "workspace.urban_air_quality.gold_monthly_summary"
    )

print("Gold monthly summary saved successfully.")

# COMMAND ----------

gold_city_verified = spark.table(
    "workspace.urban_air_quality.gold_city_summary"
)

gold_monthly_verified = spark.table(
    "workspace.urban_air_quality.gold_monthly_summary"
)

print("City records:", gold_city_verified.count())
print("City columns:", len(gold_city_verified.columns))

print("Monthly records:", gold_monthly_verified.count())
print("Monthly columns:", len(gold_monthly_verified.columns))

# COMMAND ----------

spark.sql("""
    SHOW TABLES IN workspace.urban_air_quality
""").show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold Layer - Analytical Summary
# MAGIC
# MAGIC The cleaned Silver dataset was aggregated into
# MAGIC city-level and monthly analytical summaries.
# MAGIC
# MAGIC ### Analytical Outputs
# MAGIC
# MAGIC - City summary: 26 records and 12 columns.
# MAGIC - Monthly summary: 1,005 records and 10 columns.
# MAGIC - Total reconciled observations: 707,875.
# MAGIC - Available AQI observations: 578,795.
# MAGIC - Extreme AQI observations: 11,135.
# MAGIC - Severe observations: 27,650.
# MAGIC
# MAGIC ### Key Findings
# MAGIC
# MAGIC Ahmedabad recorded the highest average AQI of 453.54,
# MAGIC followed by Delhi at 260.15 and Patna at 237.93.
# MAGIC
# MAGIC Excluding extreme AQI observations reduced Ahmedabad's
# MAGIC average AQI to 263.99.
# MAGIC
# MAGIC Ahmedabad accounted for approximately 69% of all
# MAGIC extreme AQI observations in the dataset.
# MAGIC
# MAGIC ### Analytical Limitations
# MAGIC
# MAGIC Differences in data availability, observation periods
# MAGIC and extreme measurements may influence city comparisons.
# MAGIC
# MAGIC Missing observations were not interpreted as zero
# MAGIC pollution.
# MAGIC
# MAGIC Extreme observations were retained to preserve data
# MAGIC integrity and support sensitivity analysis.
# MAGIC
# MAGIC The Gold tables provide the analytical foundation
# MAGIC for SQL queries and interactive dashboards.

# COMMAND ----------

print(
    "City-month groups without AQI:",
    monthly_summary.filter(
        F.col("aqi_observations") == 0
    ).count()
)

monthly_summary.agg(
    F.min("month").alias("first_month"),
    F.max("month").alias("last_month")
).show(truncate=False)

# COMMAND ----------

for table in [
    "gold_city_summary",
    "gold_monthly_summary"
]:
    spark.sql(f"""
        DESCRIBE DETAIL
        workspace.urban_air_quality.{table}
    """).select(
        "name", "format", "sizeInBytes"
    ).show(truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pollutant Correlation Findings
# MAGIC
# MAGIC Pearson correlation analysis was conducted between
# MAGIC AQI and twelve environmental pollutants.
# MAGIC
# MAGIC PM10 recorded the strongest positive correlation
# MAGIC with AQI at 0.6693, followed by CO at 0.5803
# MAGIC and PM2.5 at 0.5021.
# MAGIC
# MAGIC Ahmedabad recorded the highest severe pollution
# MAGIC rate at 35.31% of available AQI observations.
# MAGIC
# MAGIC Differences in measurement availability and sample
# MAGIC sizes were considered when interpreting the results.
# MAGIC
# MAGIC Correlation does not establish causation.

# COMMAND ----------

