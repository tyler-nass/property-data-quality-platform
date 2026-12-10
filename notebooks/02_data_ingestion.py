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

# MAGIC %md
# MAGIC ## Landing storage
# MAGIC
# MAGIC Upload exactly one GIS CSV into the configured volume. This notebook expects a static source
# MAGIC snapshot.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create landing volume
# MAGIC -- A managed volume holds files rather than relational tables; the GIS CSV is staged here.
# MAGIC CREATE VOLUME IF NOT EXISTS
# MAGIC     workspace.property_bronze.source_files;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Verify storage
# MAGIC -- SHOW VOLUMES confirms the landing location exists.
# MAGIC SHOW VOLUMES IN workspace.property_bronze;

# COMMAND ----------

# Inspect landing files
# dbutils.fs.ls returns file metadata; display lets you check filenames before reading.
source_path = "/Volumes/workspace/property_bronze/source_files/"

display(dbutils.fs.ls(source_path))

# COMMAND ----------

# Select a single CSV
# List comprehension filters case-insensitively; assert prevents silently selecting an ambiguous
# input.
csv_files = [
    file.path
    for file in dbutils.fs.ls(source_path)
    if file.name.lower().endswith(".csv")
]

assert len(csv_files) == 1, "Expected exactly one CSV file."

file_path = csv_files[0]

print(f"Source file: {file_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read and profile the source
# MAGIC
# MAGIC Preserve source identifiers as text before profiling and transformation.

# COMMAND ----------

# Read raw GIS data
# header uses first row as names; inferSchema=false preserves strings and leading zeros; FAILFAST
# rejects malformed CSV records when evaluated. Spark reads lazily.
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

# Inspect schema
# printSchema displays field names, types and nullability; verify raw identifiers remain strings.
df_raw.printSchema()

# COMMAND ----------

# Establish source counts
# count triggers computation; len(columns) is metadata. This establishes the reconciliation
# denominator.
raw_row_count = df_raw.count()
raw_column_count = len(df_raw.columns)

print(f"Total records: {raw_row_count:,}")
print(f"Total columns: {raw_column_count:,}")

# COMMAND ----------

# Inventory fields
# enumerate gives a numbered list for identifying candidate keys and sensitive or irrelevant
# columns.
for i, column in enumerate(df_raw.columns, start=1):
    print(f"{i}. {column}")

# COMMAND ----------

# Count missing values
# agg evaluates conditional counts for every field; when returns null for nonmissing values and
# count ignores null. Backticks protect unusual column names... THEN 1 END).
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

# Calculate completeness
# first/asDict brings a single aggregate row to Python, not the full dataset; build one output row
# per field, guard empty input and sort lowest completeness first.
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

# MAGIC %md
# MAGIC ## Persist and reconcile
# MAGIC
# MAGIC Retain existing Bronze data on rerun. Validate the persisted row count against the selected
# MAGIC input.

# COMMAND ----------

# Persist Bronze snapshot
# Delta stores the raw DataFrame; existing tables are deliberately preserved. This is not an
# incremental refresh or proof of identical content.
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

# Reconcile persisted source
# Read the table back and assert equal row counts. Equal counts detect loss or inflation but
# cannot prove identical records.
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
# MAGIC -- Independently inspect persisted count
# MAGIC -- SQL COUNT(*) checks the stored table, rather than the in-memory DataFrame.
# MAGIC SELECT COUNT(*) AS total_records
# MAGIC FROM workspace.property_bronze.taxlots_raw;

# COMMAND ----------

