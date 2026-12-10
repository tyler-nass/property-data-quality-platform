# Databricks notebook source
# MAGIC %md
# MAGIC # Property Data Quality & Operations Platform
# MAGIC
# MAGIC ## 04 - Silver Data Transformation
# MAGIC
# MAGIC ### Transformation Rules
# MAGIC 1. Standardize column names.
# MAGIC 2. Preserve business identifiers as strings.
# MAGIC 3. Remove leading and trailing whitespace.
# MAGIC 4. Convert numeric measurements to appropriate types.
# MAGIC 5. Convert empty strings to null values.
# MAGIC 6. Preserve all source records for quality review.
# MAGIC
# MAGIC ### Governance
# MAGIC Do not remove duplicate or exceptional records
# MAGIC without establishing appropriate business rules.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Standardization contract
# MAGIC
# MAGIC Retain the source row grain; normalize names, strings, and measurement types without
# MAGIC deduplicating.

# COMMAND ----------

# Read raw table
# The persisted Bronze table is the input; no mutation of source records.
from pyspark.sql import functions as F

df_bronze = spark.table(
    "workspace.property_bronze.taxlots_raw"
)

# COMMAND ----------

# Standardize schema
# select/alias rename fields, trim identifiers without losing leading zeros, try_cast numeric
# fields, replace empty strings with null.
df_silver = df_bronze.select(

    F.expr("try_cast(OBJECTID AS BIGINT)")
    .alias("object_id"),

    F.trim(F.col("TAXLOT"))
    .alias("taxlot_id"),

    F.trim(F.col("TOWNSHIP"))
    .alias("township"),

    F.trim(F.col("RANGE"))
    .alias("range"),

    F.trim(F.col("SECTION"))
    .alias("section"),

    F.trim(F.col("QUARTER"))
    .alias("quarter"),

    F.trim(F.col("SIXTEENTH"))
    .alias("sixteenth"),

    F.trim(F.col("PARCEL"))
    .alias("parcel"),

    F.trim(F.col("MAPSUP"))
    .alias("map_supplement"),

    F.trim(F.col("MAPNUMBER"))
    .alias("map_number"),

    F.trim(F.col("DIAL"))
    .alias("dial_reference"),

    F.expr("try_cast(Shape__Area AS DOUBLE)")
    .alias("shape_area"),

    F.expr("try_cast(Shape__Length AS DOUBLE)")
    .alias("shape_length")

)

df_silver = df_silver.replace("", None)

df_silver.printSchema()

# COMMAND ----------

# Reconcile transformation counts
# The projection should preserve every row; assert prevents downstream use after unexpected row
# loss or expansion.
bronze_count = df_bronze.count()
silver_count = df_silver.count()

print(f"Bronze records: {bronze_count:,}")
print(f"Silver records: {silver_count:,}")
print(f"Difference: {bronze_count - silver_count:,}")

assert bronze_count == silver_count, (
    "Record count mismatch."
)

print("PASS: Bronze and Silver counts reconcile.")

# COMMAND ----------

# Inspect cast failures and missingness
# Conditional counts capture nulls after casting; cannot distinguish originally missing values
# from invalid strings without comparing Bronze.
display(
    df_silver.agg(
        F.count(
            F.when(
                F.col("object_id").isNull(), 1
            )
        ).alias("null_object_ids"),

        F.count(
            F.when(
                F.col("shape_area").isNull(), 1
            )
        ).alias("null_shape_area"),

        F.count(
            F.when(
                F.col("shape_length").isNull(), 1
            )
        ).alias("null_shape_length")
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Persistence and verification
# MAGIC
# MAGIC Preserve an existing GIS Silver table; this is not a refresh workflow.

# COMMAND ----------

# Persist Silver
# Delta table holds standardized data. Existing table is preserved, so rerunning with changed
# input is not a full refresh.
silver_table = "workspace.property_silver.taxlots"

if spark.catalog.tableExists(silver_table):

    print(f"Table already exists: {silver_table}")
    print("Existing data preserved.")

else:

    (
        df_silver.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(silver_table)
    )

    print(f"Silver table created: {silver_table}")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Validate persisted Silver
# MAGIC -- SQL counts distinct keys and measurement range; this is a sanity check, not full validation.
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_records,
# MAGIC     COUNT(DISTINCT object_id) AS unique_objects,
# MAGIC     COUNT(DISTINCT taxlot_id) AS unique_taxlots,
# MAGIC     MIN(shape_area) AS minimum_area,
# MAGIC     MAX(shape_area) AS maximum_area
# MAGIC FROM workspace.property_silver.taxlots;

# COMMAND ----------

