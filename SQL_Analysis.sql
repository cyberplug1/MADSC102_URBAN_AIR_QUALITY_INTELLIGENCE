-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Urban Air Quality Intelligence
-- MAGIC
-- MAGIC ## SQL Analytical Processing
-- MAGIC
-- MAGIC **Course:** MADSC102 - Unlocking the Power of Big Data
-- MAGIC
-- MAGIC **Platform:** Databricks
-- MAGIC
-- MAGIC ### Objective
-- MAGIC
-- MAGIC Use SQL to extract meaningful environmental insights
-- MAGIC from the cleaned and aggregated Delta tables.
-- MAGIC
-- MAGIC ### Analytical Questions
-- MAGIC
-- MAGIC 1. Which cities recorded the highest average AQI?
-- MAGIC 2. How has air quality changed over time?
-- MAGIC 3. Which cities experience severe pollution most frequently?
-- MAGIC 4. How do extreme observations influence average AQI?
-- MAGIC 5. How complete are the available AQI measurements?

-- COMMAND ----------

USE CATALOG workspace;

-- COMMAND ----------

USE SCHEMA urban_air_quality;

-- COMMAND ----------

USE SCHEMA urban_air_quality;

-- COMMAND ----------

SHOW TABLES;

-- COMMAND ----------

SELECT
    current_catalog() AS active_catalog,
    current_schema() AS active_schema;

-- COMMAND ----------

SHOW TABLES IN workspace.urban_air_quality;

-- COMMAND ----------

SELECT
    table_catalog,
    table_schema,
    table_name
FROM workspace.information_schema.tables
WHERE table_schema = 'urban_air_quality'
ORDER BY table_name;

-- COMMAND ----------

SELECT 'Bronze' AS layer, COUNT(*) AS records
FROM workspace.urban_air_quality.bronze_air_quality

UNION ALL

SELECT 'Silver', COUNT(*)
FROM workspace.urban_air_quality.silver_air_quality

UNION ALL

SELECT 'Gold City', COUNT(*)
FROM workspace.urban_air_quality.gold_city_summary

UNION ALL

SELECT 'Gold Monthly', COUNT(*)
FROM workspace.urban_air_quality.gold_monthly_summary;

-- COMMAND ----------

SELECT
    city,
    average_aqi,
    median_aqi,
    maximum_aqi,
    aqi_availability_pct,
    DENSE_RANK() OVER (
        ORDER BY average_aqi DESC
    ) AS pollution_rank
FROM workspace.urban_air_quality.gold_city_summary
WHERE average_aqi IS NOT NULL
ORDER BY pollution_rank, city;

-- COMMAND ----------

SELECT
    DATE_TRUNC('MONTH', datetime) AS month,
    ROUND(AVG(aqi), 2) AS average_aqi,
    ROUND(
        AVG(
            CASE
                WHEN aqi_quality_flag = 'Normal'
                THEN aqi
            END
        ), 2
    ) AS average_aqi_without_extremes,
    COUNT(aqi) AS available_observations
FROM workspace.urban_air_quality.silver_air_quality
GROUP BY DATE_TRUNC('MONTH', datetime)
ORDER BY month;

-- COMMAND ----------

SELECT
    city,
    aqi_observations,
    severe_observations,
    severe_pollution_pct
FROM workspace.urban_air_quality.gold_city_summary
WHERE aqi_observations > 0
ORDER BY severe_pollution_pct DESC
LIMIT 10;

-- COMMAND ----------

SELECT
    city,
    average_aqi,
    average_aqi_without_extremes,
    extreme_observations,
    extreme_aqi_pct,
    ROUND(
        average_aqi -
        average_aqi_without_extremes, 2
    ) AS aqi_difference,
    ROUND(
        TRY_DIVIDE(
            average_aqi -
            average_aqi_without_extremes,
            average_aqi
        ) * 100, 2
    ) AS percentage_reduction
FROM workspace.urban_air_quality.gold_city_summary
WHERE extreme_observations > 0
ORDER BY percentage_reduction DESC;

-- COMMAND ----------

SELECT
    city,
    total_observations,
    aqi_observations,
    total_observations -
        aqi_observations AS missing_aqi,
    aqi_availability_pct,
    ROUND(
        100 - aqi_availability_pct, 2
    ) AS missing_aqi_pct
FROM workspace.urban_air_quality.gold_city_summary
ORDER BY missing_aqi_pct DESC;

-- COMMAND ----------

