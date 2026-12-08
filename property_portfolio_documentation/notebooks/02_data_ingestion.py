# Databricks notebook source
# MAGIC %md
# MAGIC # Property Data Quality & Operations Platform
# MAGIC
# MAGIC ## 02 - Data Ingestion
# MAGIC
# MAGIC ### Business Objective
# MAGIC Develop a repeatable workflow for ingesting,
# MAGIC standardizing, and validating publicly available
# MAGIC county property records.
# MAGIC
# MAGIC ### Data Source
# MAGIC Deschutes County Open Data Portal
# MAGIC
# MAGIC ### Architecture
# MAGIC Bronze - Raw source data
# MAGIC Silver - Standardized and validated data
# MAGIC Gold - Operational metrics and reporting
# MAGIC
# MAGIC ### Technologies
# MAGIC Databricks, Python, SQL, Delta Lake
# MAGIC
# MAGIC ### Data Governance
# MAGIC Use publicly available data only.
# MAGIC Avoid unnecessary personal identifiers.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS
# MAGIC     workspace.property_bronze.source_files;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW VOLUMES IN workspace.property_bronze;

# COMMAND ----------

source_path = "/Volumes/workspace/property_bronze/source_files/"

display(dbutils.fs.ls(source_path))

# COMMAND ----------

csv_files = [
    file.path
    for file in dbutils.fs.ls(source_path)
    if file.name.lower().endswith(".csv")
]

assert len(csv_files) == 1, "Expected exactly one CSV file."

file_path = csv_files[0]

print(f"Source file: {file_path}")

# COMMAND ----------

df_raw = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("inferSchema", "false")
    .option("mode", "FAILFAST")
    .load(file_path)
)

print("Source data loaded successfully.")

# COMMAND ----------

df_raw.printSchema()

# COMMAND ----------

raw_row_count = df_raw.count()
raw_column_count = len(df_raw.columns)

print(f"Total records: {raw_row_count:,}")
print(f"Total columns: {raw_column_count:,}")

# COMMAND ----------

for i, column in enumerate(df_raw.columns, start=1):
    print(f"{i}. {column}")

# COMMAND ----------

from pyspark.sql import functions as F

profile_df = df_raw.agg(
    *[
        F.count(
            F.when(
                F.col(f"`{c}`").isNull() |
                (F.trim(F.col(f"`{c}`")) == ""),
                1
            )
        ).alias(c)
        for c in df_raw.columns
    ]
)

display(profile_df)

# COMMAND ----------

null_counts = profile_df.first().asDict()

profile_results = [
    (
        column,
        raw_row_count,
        null_count,
        raw_row_count - null_count,
        round(
            (raw_row_count - null_count)
            / raw_row_count * 100, 2
        ) if raw_row_count else None
    )
    for column, null_count in null_counts.items()
]

df_profile = spark.createDataFrame(
    profile_results,
    """
    column_name STRING,
    total_records LONG,
    missing_records LONG,
    populated_records LONG,
    completeness_pct DOUBLE
    """
)

display(df_profile.orderBy("completeness_pct"))

# COMMAND ----------

bronze_table = "workspace.property_bronze.taxlots_raw"

if spark.catalog.tableExists(bronze_table):
    print(f"Table already exists: {bronze_table}")
    print("Existing data preserved. No changes made.")

else:
    (
        df_raw.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(bronze_table)
    )

    print(f"Bronze table created: {bronze_table}")

# COMMAND ----------

bronze_row_count = spark.table(bronze_table).count()

print(f"Source records: {raw_row_count:,}")
print(f"Bronze records: {bronze_row_count:,}")
print(f"Difference: {raw_row_count - bronze_row_count:,}")

assert raw_row_count == bronze_row_count, (
    "Data quality check failed: Record count mismatch."
)

print("PASS: Source and Bronze record counts reconcile.")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS total_records
# MAGIC FROM workspace.property_bronze.taxlots_raw;

# COMMAND ----------

