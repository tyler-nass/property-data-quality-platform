# Databricks notebook source
# MAGIC %md
# MAGIC # Property Data Quality & Operations Platform
# MAGIC
# MAGIC ## 03 - Data Profiling
# MAGIC
# MAGIC ### Business Objective
# MAGIC Evaluate the completeness, uniqueness, validity,
# MAGIC and consistency of county tax lot records.
# MAGIC
# MAGIC ### Key Questions
# MAGIC - What is the granularity of the dataset?
# MAGIC - Which fields uniquely identify records?
# MAGIC - Are there duplicate identifiers?
# MAGIC - Are geographic measurements valid?
# MAGIC - Which exceptions require further investigation?
# MAGIC
# MAGIC ### Source
# MAGIC workspace.property_bronze.taxlots_raw

# COMMAND ----------

# MAGIC %md
# MAGIC ## Source grain and identifiers
# MAGIC
# MAGIC Establish candidate keys before choosing validation or integration rules.

# COMMAND ----------

# Load Bronze and inspect grain
# spark.table references persisted data; count and schema establish baseline volume and fields.
from pyspark.sql import functions as F

bronze_table = "workspace.property_bronze.taxlots_raw"

df_bronze = spark.table(bronze_table)

total_records = df_bronze.count()

print(f"Bronze records: {total_records:,}")

df_bronze.printSchema()

# COMMAND ----------

# Compare candidate identifiers
# COUNT DISTINCT excludes nulls; compare total rows with OBJECTID, TAXLOT, MAPNUMBER and DIAL
# cardinalities. Distinctness is not proof of business-key meaning.
display(
    df_bronze.agg(
        F.count("*").alias("total_records"),

        F.countDistinct("OBJECTID")
        .alias("unique_object_ids"),

        F.countDistinct("TAXLOT")
        .alias("unique_taxlots"),

        F.countDistinct("MAPNUMBER")
        .alias("unique_map_numbers"),

        F.countDistinct("DIAL")
        .alias("unique_dial_values")
    )
)

# COMMAND ----------

# Profile repeated tax lots
# GROUP BY and count identify keys with multiple features; filter after aggregation is SQL HAVING.
# Do not deduplicate automatically.
df_duplicate_taxlots = (
    df_bronze
    .groupBy("TAXLOT")
    .agg(
        F.count("*").alias("record_count")
    )
    .filter(F.col("record_count") > 1)
    .orderBy(F.desc("record_count"))
)

print(
    f"Tax lots with multiple records: "
    f"{df_duplicate_taxlots.count():,}"
)

display(df_duplicate_taxlots.limit(20))

# COMMAND ----------

# Profile repeated object identifiers
# Grouping includes null as a group; multiple rows per object deserve review.
df_duplicate_objectids = (
    df_bronze
    .groupBy("OBJECTID")
    .count()
    .filter(F.col("count") > 1)
)

print(
    f"Duplicate OBJECTID groups: "
    f"{df_duplicate_objectids.count():,}"
)

display(df_duplicate_objectids.limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Format and measurement diagnostics
# MAGIC
# MAGIC Observed formats inform provisional rules; they do not establish authoritative county
# MAGIC standards.

# COMMAND ----------

# Profile identifier widths
# trim and length reveal observed formats; min/max and distinct lengths are evidence for
# provisional rules, not authoritative specifications. Each loop triggers a small aggregate.
identifier_columns = [
    "TAXLOT",
    "TOWNSHIP",
    "RANGE",
    "SECTION",
    "QUARTER",
    "SIXTEENTH",
    "PARCEL",
    "MAPSUP",
    "MAPNUMBER"
]

length_results = []

for column in identifier_columns:

    stats = (
        df_bronze
        .select(
            F.length(F.trim(F.col(column)))
            .alias("field_length")
        )
        .agg(
            F.min("field_length").alias("min_length"),
            F.max("field_length").alias("max_length"),
            F.countDistinct("field_length")
            .alias("distinct_lengths")
        )
        .first()
    )

    length_results.append(
        (
            column,
            stats["min_length"],
            stats["max_length"],
            stats["distinct_lengths"]
        )
    )

df_length_profile = spark.createDataFrame(
    length_results,
    """
    field_name STRING,
    min_length INT,
    max_length INT,
    distinct_lengths LONG
    """
)

display(df_length_profile)

# COMMAND ----------

# Inspect township distribution
# Group and sort counts to spot unusual frequencies or missing groups; not a geographic validity
# test.
display(
    df_bronze
    .groupBy("TOWNSHIP")
    .count()
    .orderBy(F.desc("count"))
)

# COMMAND ----------

# Inspect section distribution
# Group by section and sort labels; useful for spotting unexpected categories.
display(
    df_bronze
    .groupBy("SECTION")
    .count()
    .orderBy("SECTION")
)

# COMMAND ----------

# Probe numeric conversion
# try_cast converts invalid strings to null instead of raising a cast error; count null and
# nonpositive measurements separately. NaN/infinity require additional checks in notebook 05.
df_numeric_test = (
    df_bronze
    .withColumn(
        "area_numeric",
        F.expr("try_cast(Shape__Area AS DOUBLE)")
    )
    .withColumn(
        "length_numeric",
        F.expr("try_cast(Shape__Length AS DOUBLE)")
    )
)

display(
    df_numeric_test.agg(

        F.count(
            F.when(
                F.col("area_numeric").isNull(), 1
            )
        ).alias("missing_or_invalid_area"),

        F.count(
            F.when(
                F.col("length_numeric").isNull(), 1
            )
        ).alias("missing_or_invalid_length"),

        F.count(
            F.when(
                F.col("area_numeric") <= 0, 1
            )
        ).alias("non_positive_area"),

        F.count(
            F.when(
                F.col("length_numeric") <= 0, 1
            )
        ).alias("non_positive_length")
    )
)

# COMMAND ----------

# Inspect measurement distribution
# summary computes counts, extrema and approximate percentiles; check outliers without assuming
# units or coordinate reference system.
display(
    df_numeric_test.select(
        "area_numeric",
        "length_numeric"
    ).summary(
        "count",
        "min",
        "25%",
        "50%",
        "75%",
        "max"
    )
)

# COMMAND ----------

