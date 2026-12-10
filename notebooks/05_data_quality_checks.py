# Databricks notebook source
# MAGIC %md
# MAGIC # Property Data Quality & Operations Platform
# MAGIC
# MAGIC ## 05 - Automated Data Quality Framework
# MAGIC
# MAGIC ### Business Objective
# MAGIC Develop a repeatable validation framework that
# MAGIC identifies potential property data quality issues
# MAGIC and supports operational monitoring.
# MAGIC
# MAGIC ### Quality Dimensions
# MAGIC - Completeness
# MAGIC - Uniqueness
# MAGIC - Validity
# MAGIC - Consistency
# MAGIC
# MAGIC ### Severity Levels
# MAGIC - Critical: Core record integrity issues
# MAGIC - Warning: Potential issues requiring review
# MAGIC - Informational: Observed characteristics
# MAGIC
# MAGIC ### Business Rules
# MAGIC Preserve all source records.
# MAGIC Do not automatically remove repeated tax lots.
# MAGIC Treat observed field lengths as provisional rules.
# MAGIC Retain exceptions for investigation.
# MAGIC
# MAGIC ### Outputs
# MAGIC - Rule-level quality metrics
# MAGIC - Record-level validation exceptions
# MAGIC - Overall quality monitoring

# COMMAND ----------

# MAGIC %md
# MAGIC ## Prepare validation population
# MAGIC
# MAGIC Retain original GIS feature grain and enrich with grouped key frequencies.

# COMMAND ----------

# Set validation denominator
# Load Silver and count rows; every configured rule is applied to this population.
from pyspark.sql import functions as F

silver_table = "workspace.property_silver.taxlots"

df_silver = spark.table(silver_table)

total_records = df_silver.count()

print(f"Records available for validation: {total_records:,}")

# COMMAND ----------

# Investigate repeated tax lots
# Aggregate counts and distinct objects/maps/references plus area extrema to distinguish
# potentially legitimate multiple GIS features.
df_taxlot_counts = (
    df_silver
    .groupBy("taxlot_id")
    .agg(
        F.count("*").alias("record_count"),
        F.countDistinct("object_id")
        .alias("unique_objects"),
        F.countDistinct("map_number")
        .alias("unique_maps"),
        F.countDistinct("dial_reference")
        .alias("unique_dial_references"),
        F.min("shape_area").alias("min_area"),
        F.max("shape_area").alias("max_area")
    )
    .filter(F.col("record_count") > 1)
)

display(
    df_taxlot_counts.orderBy(
        F.desc("record_count"),
        "taxlot_id"
    )
)

# COMMAND ----------

# Inspect repeated-key detail
# Inner join returns feature rows associated with repeated nonnull taxlot keys; preserves details
# for human review.
df_repeated_records = (
    df_silver
    .join(
        df_taxlot_counts.select("taxlot_id"),
        on="taxlot_id",
        how="inner"
    )
    .select(
        "object_id",
        "taxlot_id",
        "map_number",
        "shape_area",
        "shape_length"
    )
    .orderBy("taxlot_id", "object_id")
)

display(df_repeated_records)

# COMMAND ----------

# Enrich with key frequencies
# Two grouped count tables each have one row per key; left joins retain input rows and attach
# counts. Null keys do not match with ordinary equality; assert protects grain.
df_object_counts = (
    df_silver
    .groupBy("object_id")
    .count()
    .withColumnRenamed("count", "object_count")
)

df_taxlot_frequency = (
    df_silver
    .groupBy("taxlot_id")
    .count()
    .withColumnRenamed("count", "taxlot_count")
)

df_validation = (
    df_silver
    .join(
        df_object_counts,
        on="object_id",
        how="left"
    )
    .join(
        df_taxlot_frequency,
        on="taxlot_id",
        how="left"
    )
)

assert df_validation.count() == total_records

print("PASS: Validation dataset preserves record count.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Rule execution and evidence
# MAGIC
# MAGIC Evaluate pass predicates against every row; retain rule-level metrics and one detail row per
# MAGIC failed record-rule pair.

# COMMAND ----------

# Define rule catalog
# Each tuple stores ID, dimension, severity, description and SQL pass predicate. Lengths are
# provisional; MAPSUP absence is informational; finite positive numeric checks reject NaN and
# infinity.
rules = [
    ("DQ001", "Completeness", "Critical",
     "OBJECTID populated",
     "object_id IS NOT NULL"),

    ("DQ002", "Uniqueness", "Critical",
     "OBJECTID unique",
     "object_count = 1"),

    ("DQ003", "Completeness", "Critical",
     "TAXLOT populated",
     "taxlot_id IS NOT NULL"),

    ("DQ004", "Validity", "Warning",
     "TAXLOT length equals 13",
     "length(taxlot_id) = 13"),

    ("DQ005", "Uniqueness", "Warning",
     "TAXLOT appears once",
     "taxlot_count = 1"),

    ("DQ006", "Validity", "Warning",
     "Township length equals 2",
     "length(township) = 2"),

    ("DQ007", "Validity", "Warning",
     "Range length equals 2",
     "length(range) = 2"),

    ("DQ008", "Validity", "Warning",
     "Section length equals 2",
     "length(section) = 2"),

    ("DQ009", "Validity", "Warning",
     "Quarter length equals 1",
     "length(quarter) = 1"),

    ("DQ010", "Validity", "Warning",
     "Sixteenth length equals 1",
     "length(sixteenth) = 1"),

    ("DQ011", "Validity", "Warning",
     "Parcel length equals 5",
     "length(parcel) = 5"),

    ("DQ012", "Validity", "Warning",
     "MAPNUMBER length equals 11",
     "length(map_number) = 11"),

    ("DQ013", "Completeness", "Informational",
     "MAPSUP populated",
     "map_supplement IS NOT NULL"),

    ("DQ014", "Validity", "Critical",
     "Shape area finite and positive",
     """shape_area IS NOT NULL
        AND NOT isnan(shape_area)
        AND shape_area > 0
        AND shape_area < CAST('Infinity' AS DOUBLE)"""),

    ("DQ015", "Validity", "Critical",
     "Shape length finite and positive",
     """shape_length IS NOT NULL
        AND NOT isnan(shape_length)
        AND shape_length > 0
        AND shape_length < CAST('Infinity' AS DOUBLE)"""),

    ("DQ016", "Completeness", "Warning",
     "DIAL reference populated",
     "dial_reference IS NOT NULL")
]

print(f"Validation rules configured: {len(rules)}")

# COMMAND ----------

# Evaluate all predicates
# F.expr compiles SQL strings, coalesce treats unknown as false, when converts pass/fail into 0/1
# and sum counts failures. One aggregate returns all rule totals; checks = rows times rules.
validation_expressions = [
    F.sum(
        F.when(
            F.coalesce(
                F.expr(condition),
                F.lit(False)
            ),
            0
        ).otherwise(1)
    ).alias(rule_id)

    for rule_id, dimension, severity,
        description, condition in rules
]

validation_results = (
    df_validation
    .agg(*validation_expressions)
    .first()
    .asDict()
)

print("Validation complete.")

print(
    f"Total rule evaluations: "
    f"{total_records * len(rules):,}"
)

# COMMAND ----------

# Build rule metrics
# Calculate passed = total minus flagged; PASS means zero flags, otherwise REVIEW even for
# informational rules. Explicit schema and timestamp support reporting; empty input is not guarded
# here.
quality_results = []

for rule_id, dimension, severity, description, condition in rules:

    flagged_records = validation_results[rule_id]

    passed_records = total_records - flagged_records

    pass_rate = round(
        passed_records / total_records * 100,
        6
    )

    status = (
        "PASS"
        if flagged_records == 0
        else "REVIEW"
    )

    quality_results.append(
        (
            rule_id,
            dimension,
            severity,
            description,
            total_records,
            passed_records,
            flagged_records,
            pass_rate,
            status
        )
    )

df_quality_metrics = spark.createDataFrame(
    quality_results,
    """
    rule_id STRING,
    quality_dimension STRING,
    severity STRING,
    rule_description STRING,
    total_records LONG,
    passed_records LONG,
    flagged_records LONG,
    pass_rate_pct DOUBLE,
    status STRING
    """
).withColumn(
    "validation_timestamp",
    F.current_timestamp()
)

display(df_quality_metrics.orderBy("rule_id"))

# COMMAND ----------

# Materialize exception detail
# For each failing rule create a struct; array collects candidates, explode expands to one row per
# record-rule failure, filter removes null entries.
exception_rules = [
    F.when(
        ~F.coalesce(
            F.expr(condition),
            F.lit(False)
        ),
        F.struct(
            F.lit(rule_id).alias("rule_id"),
            F.lit(dimension).alias("quality_dimension"),
            F.lit(severity).alias("severity"),
            F.lit(description).alias("rule_description")
        )
    )

    for rule_id, dimension, severity,
        description, condition in rules
]

df_exceptions = (
    df_validation
    .withColumn(
        "exceptions",
        F.array(*exception_rules)
    )
    .withColumn(
        "exception",
        F.explode("exceptions")
    )
    .filter(F.col("exception").isNotNull())
    .select(
        "object_id",
        "taxlot_id",
        "exception.*"
    )
    .withColumn(
        "validation_timestamp",
        F.current_timestamp()
    )
)

display(
    df_exceptions.orderBy(
        "rule_id",
        "taxlot_id"
    )
)

# COMMAND ----------

# Reconcile rule totals to detail
# Sum flagged counts and compare with exploded rows. Distinct object IDs are not necessarily
# distinct source rows; null object IDs form one distinct group here.
total_rule_exceptions = (
    df_quality_metrics
    .agg(F.sum("flagged_records"))
    .first()[0]
)

exception_row_count = df_exceptions.count()

affected_records = (
    df_exceptions
    .select("object_id")
    .distinct()
    .count()
)

print(f"Total rule exceptions: {total_rule_exceptions:,}")

print(f"Exception table rows: {exception_row_count:,}")

print(f"Distinct affected objects: {affected_records:,}")

assert total_rule_exceptions == exception_row_count

print("PASS: Exception counts reconcile.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Publish monitoring outputs
# MAGIC
# MAGIC Replace current Gold snapshots and persist the predicate catalog for controlled testing.

# COMMAND ----------

# Publish Gold outputs
# Loop through named DataFrames and overwrite Delta tables. Latest snapshot replaces previous
# results; not historical trend storage.
gold_tables = {
    "workspace.property_gold.data_quality_metrics":
        df_quality_metrics,

    "workspace.property_gold.validation_exceptions":
        df_exceptions
}

for table_name, dataframe in gold_tables.items():

    (
        dataframe.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(table_name)
    )

    print(f"Gold table saved: {table_name}")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Summarize dimensions
# MAGIC -- GROUP BY dimension rolls up rule counts and exception occurrences; rules passed is not the
# MAGIC -- number of records passed.
# MAGIC SELECT
# MAGIC     quality_dimension,
# MAGIC     COUNT(*) AS rules_evaluated,
# MAGIC     SUM(
# MAGIC         CASE WHEN status = 'PASS'
# MAGIC         THEN 1 ELSE 0 END
# MAGIC     ) AS rules_passed,
# MAGIC     SUM(flagged_records) AS total_exceptions
# MAGIC FROM workspace.property_gold.data_quality_metrics
# MAGIC GROUP BY quality_dimension
# MAGIC ORDER BY quality_dimension;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Summarize overall checks
# MAGIC -- Sum per-rule denominators and outcomes; critical exceptions are a subset. Overall pass rate is
# MAGIC -- per check, not per property.
# MAGIC SELECT
# MAGIC     MAX(total_records) AS records_evaluated,
# MAGIC     COUNT(*) AS rules_evaluated,
# MAGIC     SUM(total_records) AS total_checks,
# MAGIC     SUM(passed_records) AS checks_passed,
# MAGIC     SUM(flagged_records) AS total_exceptions,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE WHEN severity = 'Critical'
# MAGIC         THEN flagged_records ELSE 0 END
# MAGIC     ) AS critical_exceptions,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * SUM(passed_records)
# MAGIC         / SUM(total_records),
# MAGIC         6
# MAGIC     ) AS overall_check_pass_rate_pct
# MAGIC
# MAGIC FROM workspace.property_gold.data_quality_metrics;

# COMMAND ----------

# Persist rule configuration
# Explicit schema preserves SQL predicates for reuse by synthetic tests. This is a saved catalog,
# not a fully externalized rule engine: rules are authored above.
df_rule_config = spark.createDataFrame(
    rules,
    """
    rule_id STRING,
    quality_dimension STRING,
    severity STRING,
    rule_description STRING,
    validation_condition STRING
    """
)

(
    df_rule_config.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(
        "workspace.property_gold.validation_rules"
    )
)

display(df_rule_config)

# COMMAND ----------

