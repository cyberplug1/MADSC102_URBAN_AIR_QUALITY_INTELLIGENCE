Urban Air Quality Intelligence – India (2015–2020)
1. Academic Information
Information	Details
Student	Abdul Sheriff Cole
Programme	MSc Business Analytics and Data Science
Course	MADSC102 – Unlocking the Power of Big Data
Lecturer	Hachem Sfar
Assessment	Final Examination
Platform	Databricks
Academic Year	2026/2027
2. Project Overview
Urban Air Quality Intelligence is a data engineering and analytics project designed to investigate historical air pollution patterns across 26 Indian cities.

The project demonstrates how Databricks, Apache Spark, PySpark, Delta Lake and SQL can be used to transform raw environmental data into structured analytical information through a Medallion architecture.

3. Problem Statement
Air quality datasets contain substantial volumes of historical observations, missing measurements and extreme pollution readings. These characteristics create challenges when analysing environmental conditions and comparing pollution levels across cities.

This project addresses these challenges by developing a structured data processing pipeline that preserves original observations, improves data quality and produces meaningful analytical insights.

4. Project Objectives
Ingest historical air quality data into Databricks.

Clean and transform raw data using PySpark.

Implement Bronze, Silver and Gold processing layers.

Store processed datasets as permanent Delta tables.

Investigate geographical and historical pollution patterns.

Evaluate the impact of extreme AQI observations.

Develop an interactive SQL dashboard.

Document the implementation through GitHub.

5. Dataset Description
The dataset was obtained from Kaggle.

Source: Rohan Rao – Air Quality Data in India

Dataset link: https://www.kaggle.com/datasets/rohanrao/air-quality-data-in-india

Selected file: city_hour.csv

Dataset characteristic	Value
Original observations	707,875
Original columns	16
Cities covered	26
Observation frequency	Hourly
First observation	1 January 2015, 01:00
Last observation	1 July 2020, 00:00
The dataset includes measurements of PM2.5, PM10, NO, NO2, NOx, NH3, CO, SO2, O3, Benzene, Toluene, Xylene, AQI and AQI categories.

6. Technology Stack
Technology	Purpose
Databricks	Unified data processing and analytics platform
Apache Spark	Distributed data processing
PySpark	Data ingestion, cleaning and transformation
Delta Lake	Persistent and reliable table storage
Unity Catalog	Data organisation and governance
Databricks SQL	Analytical queries
Databricks AI/BI Dashboard	Interactive visualisation
GitHub	Source code management and documentation
7. Data Architecture
The project follows the Medallion architecture.

flowchart TD
    A[Kaggle CSV Dataset] --> B[Databricks Volume]
    B --> C[Bronze Layer]
    C --> D[Silver Layer]
    D --> E[Gold City Summary]
    D --> F[Gold Monthly Summary]
    D --> G[SQL Analysis]
    E --> G
    F --> G
    D --> H[Interactive Dashboard]
This architecture separates raw data ingestion, data quality management and analytical processing.

8. Bronze Layer – Data Ingestion
The Bronze layer preserves the original dataset.

Implementation activities included:

Uploading the CSV file to a Databricks volume.

Reading the dataset using PySpark.

Inspecting the schema and source records.

Identifying missing values.

Checking duplicate records and city-timestamp combinations.

Saving the dataset as a permanent Delta table.

Results:

Metric	Result
Original records	707,875
Saved records	707,875
Columns	16
Duplicate records	0
Data retention	100%
Delta table: workspace.urban_air_quality.bronze_air_quality

9. Silver Layer – Data Cleaning
The Silver layer improves data consistency and prepares the dataset for analysis.

The main transformations included:

Standardising column names.

Converting pollutant measurements into numeric data types.

Converting datetime values into timestamps.

Checking invalid, negative and non-finite measurements.

Profiling missing observations.

Validating city and timestamp identifiers.

Creating an AQI quality flag.

Missing pollutant measurements were retained rather than replaced with artificial values. This decision avoids introducing unsupported environmental measurements.

AQI Quality Classification
Classification	Definition	Observations
Normal	Available AQI not exceeding 500	567,660
Extreme	AQI greater than 500	11,135
Missing	AQI unavailable	129,080
Total	All observations	707,875
The Normal flag represents the analytical reporting range and does not necessarily indicate healthy air quality.

Extreme values were retained to preserve the original evidence and support sensitivity analysis.

Delta table: workspace.urban_air_quality.silver_air_quality

10. Gold Layer – Analytical Processing
The Gold layer transforms cleaned observations into analytical summaries.

Two analytical tables were created:

Table	Records	Purpose
gold_city_summary	26	City-level pollution comparisons
gold_monthly_summary	1,005	Monthly pollution trends by city
The analytical measures include average AQI, observation counts, severe pollution rates, extreme observation counts and AQI data availability.

The aggregated observation totals were reconciled against the Silver layer.

11. Delta Lake Storage
Four permanent Delta tables were created within the workspace.urban_air_quality schema.

Table	Records
bronze_air_quality	707,875
silver_air_quality	707,875
gold_city_summary	26
gold_monthly_summary	1,005
Delta Lake provides capabilities including ACID transactions, schema management and table versioning.

12. SQL Analytical Queries
Five analytical SQL queries were implemented.

Query	Analytical purpose
Query 1	Rank cities according to average AQI
Query 2	Analyse historical monthly AQI trends
Query 3	Identify cities with the highest severe pollution rates
Query 4	Evaluate the impact of extreme AQI observations
Query 5	Assess missing AQI observations by city
These queries demonstrate aggregation, grouping, ranking, filtering and analytical calculations.

13. Interactive Dashboard
The Databricks dashboard provides an interactive interface for exploring the cleaned dataset.
<img width="1280" height="800" alt="Screenshot 2026-12-10 at 5 46 35 PM" src="https://github.com/user-attachments/assets/5de0ab0e-468e-46a9-9e2a-ac08f8842bb1" />
<img width="1280" height="800" alt="Screenshot 2026-12-10 at 5 48 10 PM" src="https://github.com/user-attachments/assets/becefe11-2204-458b-b338-dd830a982a50" />
<img width="1280" height="800" alt="Screenshot 2026-12-10 at 5 47 47 PM" src="https://github.com/user-attachments/assets/03b98de8-f65d-4aff-8fcf-1b45748227c5" />



Visualisations
Average AQI by City

Historical Monthly AQI Trends

Severe Pollution Rate by City

KPI Indicators
KPI	Overall result
Total observations	707,875
Cities covered	26
Average AQI	166.41
AQI data availability	81.77%
Interactive Filters
City multi-selection filter

Observation date filter

The dashboard configuration is included in this repository as a Databricks dashboard JSON export.

14. Key Analytical Findings
Overall Air Quality
Statistical measure	AQI
Minimum	8
Maximum	3,133
Mean	166.41
Median	116
90th percentile	335
95th percentile	397
99th percentile	620
The difference between the mean and median indicates that high AQI observations influence the overall average.

Cities with the Highest Average AQI
City	Average AQI
Ahmedabad	453.54
Delhi	260.15
Patna	237.93
Gurugram	223.88
Lucknow	218.27
Severe Pollution
Ahmedabad recorded the highest severe pollution rate at approximately 35.31% of its available AQI observations, followed by Delhi at 12.48% and Patna at 11.40%.

Extreme Value Sensitivity Analysis
Measure	Result
Average AQI including extremes	166.41
Average AQI excluding extremes	152.30
Absolute reduction	14.11
Percentage reduction	8.48%
Extreme observations account for approximately 1.92% of available AQI measurements but have a noticeable influence on the overall average.

This demonstrates the importance of investigating extreme observations rather than automatically deleting them.

Pollutant Correlation Analysis
Pollutant	Pearson correlation with AQI
PM10	0.6693
CO	0.5803
PM2.5	0.5021
NO2	0.4287
These were among the strongest positive correlations identified in the exploratory analysis.

Correlations were calculated using available paired observations. Correlation does not establish causation, and AQI is itself derived from pollutant measurements.

15. Repository Structure
File	Description
Bronze _Ingestion.py	Raw data ingestion and validation
Silver Layer_Data_Cleaning.py	Data cleaning and quality management
Gold_Air_Quality_Analytics.py	Analytical aggregations and exploratory analysis
SQL_Analysis.sql	SQL analytical queries
Urban Air Quality Intelligence - India (2015-2020).lvdash.json	Exported dashboard configuration
README.md	Project documentation
16. Reproducing the Project
Download city_hour.csv from the referenced Kaggle dataset.

Open a Databricks workspace with suitable compute and Unity Catalog permissions.

Create the urban_air_quality schema within the workspace catalog.

Create a volume named raw_data.

Upload the CSV file to:

/Volumes/workspace/urban_air_quality/raw_data/city_hour.csv

Import the Python and SQL source files as Databricks notebooks.

Execute the Bronze ingestion notebook.

Execute the Silver cleaning notebook.

Execute the Gold analytics notebook.

Execute the SQL analysis notebook.

Import the dashboard JSON into Databricks.

Configure an available SQL warehouse and verify dataset connections.

If a different catalog or schema is used, update the corresponding paths and table references.

The notebooks use overwrite mode when saving tables. They should therefore be executed within a dedicated project schema.

The raw dataset and physical Delta tables are not distributed through this repository.

17. Limitations
Approximately 18.23% of AQI observations are missing.

Data availability varies across cities and periods.

Extreme observations may represent unusual environmental events or measurement anomalies.

The causes of extreme readings cannot be established from the dataset alone.

July 2020 contains only a partial observation period.

Pooled AQI averages are influenced by differences in observation coverage across cities.

Historical observations should not be interpreted as current air quality conditions.

The project focuses on descriptive analytics rather than predictive modelling.

18. Conclusion
This project demonstrates an end-to-end data engineering and analytics workflow using Databricks.

Through the implementation of the Medallion architecture, 707,875 historical observations were ingested, validated, transformed and analysed.

The combination of PySpark, Delta Lake, SQL and interactive visualisation demonstrates how raw environmental data can be transformed into meaningful analytical information while maintaining transparency about data quality and analytical limitations.

19. References
Rao, R. Air Quality Data in India. Kaggle. https://www.kaggle.com/datasets/rohanrao/air-quality-data-in-india

Databricks Documentation. https://docs.databricks.com/

Apache Spark Documentation. https://spark.apache.org/docs/latest/

Delta Lake Documentation. https://docs.delta.io/
