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

from pyspark.sql import functions as F

bronze_table = "workspace.property_bronze.taxlots_raw"

df_bronze = spark.table(bronze_table)

total_records = df_bronze.count()

print(f"Bronze records: {total_records:,}")

df_bronze.printSchema()

# COMMAND ----------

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

display(
    df_bronze
    .groupBy("TOWNSHIP")
    .count()
    .orderBy(F.desc("count"))
)

# COMMAND ----------

display(
    df_bronze
    .groupBy("SECTION")
    .count()
    .orderBy("SECTION")
)

# COMMAND ----------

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

