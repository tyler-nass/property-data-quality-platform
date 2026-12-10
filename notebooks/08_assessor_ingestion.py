# Databricks notebook source
# MAGIC %md
# MAGIC # Property Data Quality & Operations Platform
# MAGIC
# MAGIC ## 08 - Assessor Account Data Ingestion
# MAGIC
# MAGIC ### Business Objective
# MAGIC Expand the existing property data quality platform
# MAGIC by integrating county GIS tax lot records with
# MAGIC assessor account data.
# MAGIC
# MAGIC ### Business Requirements
# MAGIC - Preserve original source identifiers.
# MAGIC - Establish assessor dataset granularity.
# MAGIC - Identify cross-source relationships.
# MAGIC - Evaluate unmatched records.
# MAGIC - Prevent unintended row multiplication.
# MAGIC - Reconcile source and destination counts.
# MAGIC
# MAGIC ### Data Governance
# MAGIC Use publicly available county data.
# MAGIC Exclude unnecessary personal information from
# MAGIC reporting and public repository contents.
# MAGIC Preserve existing GIS datasets and quality metrics.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Assessor landing and minimization
# MAGIC
# MAGIC Use a separate volume and explicit field allowlist. Original CSV remains in landing storage.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create separate assessor landing volume
# MAGIC -- Keeps independent source files distinct from GIS inputs.
# MAGIC CREATE VOLUME IF NOT EXISTS
# MAGIC     workspace.property_bronze.assessor_source_files;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Verify landing volume
# MAGIC -- SHOW VOLUMES checks the storage namespace.
# MAGIC SHOW VOLUMES IN workspace.property_bronze;

# COMMAND ----------

# Inspect assessor files
# List file metadata before reading.
source_path = (
    "/Volumes/workspace/property_bronze/"
    "assessor_source_files/"
)

display(dbutils.fs.ls(source_path))

# COMMAND ----------

# Select one assessor CSV
# Assert exactly one matching file; avoid accidental ingestion of multiple snapshots.
csv_files = [
    file.path
    for file in dbutils.fs.ls(source_path)
    if file.name.lower().endswith(".csv")
]

assert len(csv_files) == 1, (
    "Expected exactly one assessor CSV file."
)

file_path = csv_files[0]

print(f"Source file: {file_path}")

# COMMAND ----------

# Read and minimize assessor data
# Read strings to preserve identifiers; validate required approved columns and select only those
# needed. Exclude street address components before persisting Bronze; raw uploaded file still
# exists in the volume. Count and assert nonempty and row preservation.
from pyspark.sql import functions as F

df_assessor_source = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("inferSchema", "false")
    .option("multiLine", "true")
    .option("mode", "FAILFAST")
    .load(file_path)
)

# Retain only necessary source fields
approved_columns = [
    "TaxLot",
    "City",
    "State",
    "Zip",
    "Subdiv_Code",
    "Subdivision",
    "Block",
    "Lot",
    "MA",
    "SA",
    "Percent_Good",
    "LegalLot",
    "UGB",
    "FirePatrol",
    "NH"
]

# Verify expected source columns exist
missing_columns = [
    c for c in approved_columns
    if c not in df_assessor_source.columns
]

assert not missing_columns, (
    f"Missing expected columns: {missing_columns}"
)

# Apply column selection
df_assessor_raw = df_assessor_source.select(
    *approved_columns
)

# Validate record preservation
source_count = df_assessor_source.count()
assessor_raw_count = df_assessor_raw.count()

assert source_count > 0, "Source file is empty."
assert source_count == assessor_raw_count

print(f"Source records: {source_count:,}")
print(f"Retained records: {assessor_raw_count:,}")
print(f"Original columns: {len(df_assessor_source.columns)}")
print(f"Retained columns: {len(df_assessor_raw.columns)}")

print(
    f"Excluded columns: "
    f"{len(df_assessor_source.columns) - len(df_assessor_raw.columns)}"
)

print("PASS: Data minimization and record reconciliation.")

# COMMAND ----------

# Inspect retained field types
# Confirm all selected raw fields and types before profiling.
df_assessor_raw.printSchema()

# COMMAND ----------

# Inventory retained columns
# Number field names to make the allowlist visible.
for i, column in enumerate(
    df_assessor_raw.columns,
    start=1
):
    print(f"{i}. {column}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Assess key compatibility
# MAGIC
# MAGIC Profile missingness, key format and frequency before measuring overlap.

# COMMAND ----------

# Profile completeness
# Conditional counts treat null and trimmed blanks as missing; convert single aggregate to field-
# level rows and sort by missing count.
profile_counts = df_assessor_raw.agg(
    *[
        F.count(
            F.when(
                F.col(f"`{c}`").isNull() |
                (F.trim(F.col(f"`{c}`")) == ""),
                1
            )
        ).alias(c)
        for c in df_assessor_raw.columns
    ]
).first().asDict()

profile_results = [
    (
        column,
        assessor_raw_count,
        missing_count,
        assessor_raw_count - missing_count,
        round(
            (assessor_raw_count - missing_count)
            / assessor_raw_count * 100,
            6
        )
    )
    for column, missing_count in profile_counts.items()
]

df_assessor_profile = spark.createDataFrame(
    profile_results,
    """
    column_name STRING,
    total_records LONG,
    missing_records LONG,
    populated_records LONG,
    completeness_pct DOUBLE
    """
)

display(
    df_assessor_profile.orderBy(
        F.desc("missing_records")
    )
)

# COMMAND ----------

# Find candidate taxlot field
# Normalize column names for discovery, then require exactly one candidate. This is schema-name
# matching, not fuzzy property matching.
taxlot_candidates = [
    c for c in df_assessor_raw.columns
    if c.lower().replace("_", "").replace(" ", "")
    == "taxlot"
]

print(f"Potential tax lot fields: {taxlot_candidates}")

assert len(taxlot_candidates) == 1, (
    "Expected one tax lot identifier field."
)

taxlot_column = taxlot_candidates[0]

print(f"Selected join candidate: {taxlot_column}")

# COMMAND ----------

# Profile key population and uniqueness
# Trim and null empty IDs; compare rows, distinct nonnull IDs and missing IDs.
df_assessor_keys = df_assessor_raw.select(
    F.trim(
        F.col(f"`{taxlot_column}`")
    ).alias("taxlot_id")
).replace("", None)

display(
    df_assessor_keys.agg(
        F.count("*").alias("total_records"),

        F.countDistinct("taxlot_id")
        .alias("distinct_taxlots"),

        F.count(
            F.when(
                F.col("taxlot_id").isNull(), 1
            )
        ).alias("missing_taxlot_ids")
    )
)

# COMMAND ----------

# Inspect identifier lengths
# GROUP BY observed widths; compare against GIS format before joining.
display(
    df_assessor_keys
    .withColumn(
        "identifier_length",
        F.length("taxlot_id")
    )
    .groupBy("identifier_length")
    .count()
    .orderBy("identifier_length")
)

# COMMAND ----------

# Inspect account-key frequency
# Group nonnull keys and then group by frequency; establishes whether assessor grain is one or
# many rows per key.
df_assessor_frequency = (
    df_assessor_keys
    .filter(F.col("taxlot_id").isNotNull())
    .groupBy("taxlot_id")
    .agg(
        F.count("*").alias("account_records")
    )
)

display(
    df_assessor_frequency
    .groupBy("account_records")
    .agg(
        F.count("*").alias("distinct_taxlots")
    )
    .orderBy("account_records")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Coverage and persistence
# MAGIC
# MAGIC Compare distinct nonnull keys in both directions, then persist the minimized source snapshot.

# COMMAND ----------

# Build distinct key sets
# Select, filter nulls and distinct on each side to compare identifier coverage without row
# multiplication.
df_gis = spark.table(
    "workspace.property_silver.taxlots"
)

gis_keys = (
    df_gis
    .select("taxlot_id")
    .filter(F.col("taxlot_id").isNotNull())
    .distinct()
)

assessor_keys = (
    df_assessor_keys
    .filter(F.col("taxlot_id").isNotNull())
    .distinct()
)

print(f"Distinct GIS tax lots: {gis_keys.count():,}")
print(f"Distinct assessor tax lots: {assessor_keys.count():,}")

# COMMAND ----------

# Compare coverage both directions
# Inner join gives overlap; left anti joins return unmatched keys from each source. Divide overlap
# by each source key count separately, not by sum of source rows.
matched_keys = gis_keys.join(
    assessor_keys,
    on="taxlot_id",
    how="inner"
)

gis_only = gis_keys.join(
    assessor_keys,
    on="taxlot_id",
    how="left_anti"
)

assessor_only = assessor_keys.join(
    gis_keys,
    on="taxlot_id",
    how="left_anti"
)

matched_count = matched_keys.count()
gis_only_count = gis_only.count()
assessor_only_count = assessor_only.count()

gis_key_count = gis_keys.count()
assessor_key_count = assessor_keys.count()

print(f"Matched tax lots: {matched_count:,}")
print(f"GIS-only tax lots: {gis_only_count:,}")
print(f"Assessor-only tax lots: {assessor_only_count:,}")

print(
    f"GIS match rate: "
    f"{matched_count / gis_key_count * 100:.4f}%"
)

if assessor_key_count:
    print(
        f"Assessor match rate: "
        f"{matched_count / assessor_key_count * 100:.4f}%"
    )

# COMMAND ----------

# Reconcile key partitions
# Matched plus left-only must equal GIS keys; matched plus right-only must equal assessor keys.
# This proves counts partition, not that property attributes agree.
assert (
    matched_count + gis_only_count
    == gis_key_count
), "GIS key reconciliation failed."

assert (
    matched_count + assessor_only_count
    == assessor_key_count
), "Assessor key reconciliation failed."

print("PASS: GIS key reconciliation.")
print("PASS: Assessor key reconciliation.")

# COMMAND ----------

# Persist minimized Bronze
# Keep existing assessor table if present; read back and assert count equals current source. Count
# alone cannot detect stale same-sized snapshot.
assessor_bronze_table = (
    "workspace.property_bronze.assessor_accounts_raw"
)

if spark.catalog.tableExists(assessor_bronze_table):
    print("Bronze assessor table already exists.")

else:
    (
        df_assessor_raw.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(assessor_bronze_table)
    )

    print("Bronze assessor table created.")

persisted_count = spark.table(
    assessor_bronze_table
).count()

assert persisted_count == assessor_raw_count

print(f"Persisted records: {persisted_count:,}")
print("PASS: Assessor Bronze reconciliation.")

# COMMAND ----------

