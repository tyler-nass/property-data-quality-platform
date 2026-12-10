# Databricks notebook source
# MAGIC %md
# MAGIC # Property Data Quality & Operations Platform
# MAGIC
# MAGIC ## 09 - Cross-Source Property Data Integration
# MAGIC
# MAGIC ### Business Objective
# MAGIC Evaluate integration coverage and consistency
# MAGIC between county GIS tax lots and assessor records.
# MAGIC
# MAGIC ### Business Requirements
# MAGIC - Preserve the grain of each source.
# MAGIC - Standardize tax lot identifiers.
# MAGIC - Identify matched and unmatched records.
# MAGIC - Prevent unintended row multiplication.
# MAGIC - Reconcile records from both sources.
# MAGIC - Support operational exception investigation.
# MAGIC
# MAGIC ### Governance
# MAGIC Unmatched identifiers are review indicators,
# MAGIC not confirmed source-data defects.
# MAGIC
# MAGIC Do not publish individual property addresses
# MAGIC or raw source extracts.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Assessor standardization and grain
# MAGIC
# MAGIC Require one nonnull assessor row per taxlot for this snapshot.

# COMMAND ----------

# Load both sources
# Read standardized GIS and minimized assessor Bronze; establish separate source row counts.
from pyspark.sql import functions as F

df_gis = spark.table(
    "workspace.property_silver.taxlots"
)

df_assessor_bronze = spark.table(
    "workspace.property_bronze.assessor_accounts_raw"
)

print(f"GIS records: {df_gis.count():,}")
print(
    f"Assessor records: "
    f"{df_assessor_bronze.count():,}"
)

# COMMAND ----------

# Standardize assessor fields
# Mapping dictionary drives trim and rename; replace blank strings with null and uppercase city.
# Keys and ZIP remain strings; no fuzzy matching.
column_mapping = {
    "TaxLot": "taxlot_id",
    "City": "city",
    "State": "state",
    "Zip": "zip_code",
    "Subdiv_Code": "subdivision_code",
    "Subdivision": "subdivision",
    "Block": "block",
    "Lot": "lot",
    "MA": "ma",
    "SA": "sa",
    "Percent_Good": "percent_good",
    "LegalLot": "legal_lot",
    "UGB": "ugb",
    "FirePatrol": "fire_patrol",
    "NH": "nh"
}

df_assessor_silver = (
    df_assessor_bronze.select(
        *[
            F.trim(F.col(source))
            .alias(target)
            for source, target
            in column_mapping.items()
        ]
    )
    .replace("", None)
)

df_assessor_silver = (
    df_assessor_silver.withColumn(
        "city",
        F.upper(F.col("city"))
    )
)

df_assessor_silver.printSchema()

# COMMAND ----------

# Enforce assessor grain
# Require row preservation, unique nonnull taxlot IDs and no missing keys. A future multi-account
# source would require revised grain logic.
assessor_stats = (
    df_assessor_silver.agg(
        F.count("*").alias("total_records"),

        F.countDistinct("taxlot_id")
        .alias("unique_taxlots"),

        F.count(
            F.when(
                F.col("taxlot_id").isNull(), 1
            )
        ).alias("missing_taxlots")
    ).first()
)

assert assessor_stats["total_records"] == (
    df_assessor_bronze.count()
)

assert assessor_stats["unique_taxlots"] == (
    assessor_stats["total_records"]
)

assert assessor_stats["missing_taxlots"] == 0

print("PASS: Record count reconciliation.")
print("PASS: Unique tax lot identifiers.")
print("PASS: Required identifiers populated.")

display(
    df_assessor_silver.agg(
        F.count("*").alias("total_records"),
        F.countDistinct("taxlot_id")
        .alias("distinct_taxlots")
    )
)

# COMMAND ----------

# Publish assessor Silver
# Overwrite Delta table and read back to reconcile count; unlike original GIS Silver, this is a
# replacement snapshot.
assessor_silver_table = (
    "workspace.property_silver.assessor_accounts"
)

(
    df_assessor_silver.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(assessor_silver_table)
)

assert spark.table(
    assessor_silver_table
).count() == assessor_stats["total_records"]

print("PASS: Assessor Silver table saved.")

# COMMAND ----------

# Inspect joint missingness
# Boolean groupings reveal co-occurrence of missing MA, SA and NH fields; no business
# interpretation of these codes without definitions.
display(
    df_assessor_silver
    .groupBy(
        F.col("ma").isNull().alias("ma_missing"),
        F.col("sa").isNull().alias("sa_missing"),
        F.col("nh").isNull().alias("nh_missing")
    )
    .count()
    .orderBy(F.desc("count"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Integration and reconciliation
# MAGIC
# MAGIC Aggregate GIS features before joining to retain both source populations without fanout.

# COMMAND ----------

# Aggregate GIS to taxlot grain
# Exclude null IDs, then count features and distinct object/map IDs per key. Keep multiplicity as
# metadata rather than dropping feature records; later assertion catches excluded rows.
df_gis_summary = (
    df_gis
    .filter(F.col("taxlot_id").isNotNull())

    .groupBy("taxlot_id")

    .agg(
        F.count("*").alias("gis_record_count"),

        F.countDistinct("object_id")
        .alias("unique_gis_objects"),

        F.countDistinct("map_number")
        .alias("unique_map_numbers")
    )
)

display(
    df_gis_summary.agg(
        F.count("*").alias("distinct_taxlots"),

        F.sum("gis_record_count")
        .alias("original_gis_records"),

        F.max("gis_record_count")
        .alias("max_records_per_taxlot")
    )
)

# COMMAND ----------

# Integrate at common grain
# Assessor uniqueness allows one row per key with count=1. Full outer join retains all nonnull
# keys; fill only numeric counts with zero; classify matched, GIS only and assessor only. Multiple
# GIS features remain flagged.
df_assessor_summary = (
    df_assessor_silver.select(
        "taxlot_id",
        "city",
        "zip_code",
        "subdivision"
    )

    .withColumn(
        "assessor_record_count",
        F.lit(1)
    )
)

df_integration = (

    df_gis_summary

    .join(
        df_assessor_summary,
        on="taxlot_id",
        how="full_outer"
    )

    .fillna(
        0,
        subset=[
            "gis_record_count",
            "unique_gis_objects",
            "unique_map_numbers",
            "assessor_record_count"
        ]
    )

    .withColumn(
        "match_status",

        F.when(
            (F.col("gis_record_count") > 0) &
            (F.col("assessor_record_count") > 0),
            "Matched"
        )

        .when(
            F.col("gis_record_count") > 0,
            "GIS Only"
        )

        .otherwise("Assessor Only")
    )

    .withColumn(
        "multiple_gis_features",
        F.col("gis_record_count") > 1
    )
)

display(
    df_integration
    .groupBy("match_status")
    .count()
)

# COMMAND ----------

# Reconcile both source populations
# Assert one output row per distinct key and sums of source-count columns equal original row
# totals. Source records are accounted for, not all attributes copied into Gold.
integration_stats = (
    df_integration.agg(
        F.count("*").alias("integrated_rows"),

        F.countDistinct("taxlot_id")
        .alias("unique_keys"),

        F.sum("gis_record_count")
        .alias("gis_records_preserved"),

        F.sum("assessor_record_count")
        .alias("assessor_records_preserved")
    ).first()
)

assert integration_stats["integrated_rows"] == (
    integration_stats["unique_keys"]
)

assert integration_stats["gis_records_preserved"] == (
    df_gis.count()
)

assert integration_stats["assessor_records_preserved"] == (
    df_assessor_silver.count()
)

print(
    f"Integrated tax lot keys: "
    f"{integration_stats['integrated_rows']:,}"
)

print(
    f"GIS records accounted for: "
    f"{integration_stats['gis_records_preserved']:,}"
)

print(
    f"Assessor records accounted for: "
    f"{integration_stats['assessor_records_preserved']:,}"
)

print("PASS: Integrated key uniqueness.")
print("PASS: GIS record reconciliation.")
print("PASS: Assessor record reconciliation.")

# COMMAND ----------

# Publish integration snapshot
# Overwrite the Gold Delta table at one row per taxlot key.
(
    df_integration.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(
        "workspace.property_gold.property_integration"
    )
)

print("Gold property integration table saved.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Operational coverage views
# MAGIC
# MAGIC Report directional match rates and locality exceptions using explicitly defined denominators.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Define coverage KPIs
# MAGIC -- CTE counts keys and sums source rows; NULLIF guards ratios. GIS and assessor match rates use
# MAGIC -- different denominators; total source rows is not distinct properties.
# MAGIC CREATE OR REPLACE VIEW
# MAGIC workspace.property_gold.v_integration_overview AS
# MAGIC
# MAGIC WITH metrics AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         COUNT(*) AS integrated_keys,
# MAGIC
# MAGIC         COUNT_IF(gis_record_count > 0)
# MAGIC             AS distinct_gis_taxlots,
# MAGIC
# MAGIC         COUNT_IF(assessor_record_count > 0)
# MAGIC             AS distinct_assessor_taxlots,
# MAGIC
# MAGIC         SUM(gis_record_count)
# MAGIC             AS gis_source_records,
# MAGIC
# MAGIC         SUM(assessor_record_count)
# MAGIC             AS assessor_source_records,
# MAGIC
# MAGIC         COUNT_IF(match_status = 'Matched')
# MAGIC             AS matched_taxlots,
# MAGIC
# MAGIC         COUNT_IF(match_status = 'GIS Only')
# MAGIC             AS gis_only_taxlots,
# MAGIC
# MAGIC         COUNT_IF(match_status = 'Assessor Only')
# MAGIC             AS assessor_only_taxlots,
# MAGIC
# MAGIC         COUNT_IF(multiple_gis_features)
# MAGIC             AS taxlots_with_multiple_gis_features
# MAGIC
# MAGIC     FROM workspace.property_gold.property_integration
# MAGIC
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     *,
# MAGIC
# MAGIC     gis_source_records + assessor_source_records
# MAGIC         AS total_source_records,
# MAGIC
# MAGIC     gis_only_taxlots + assessor_only_taxlots
# MAGIC         AS unmatched_taxlots,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * matched_taxlots
# MAGIC         / NULLIF(distinct_gis_taxlots, 0),
# MAGIC         6
# MAGIC     ) AS gis_match_rate_pct,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * matched_taxlots
# MAGIC         / NULLIF(distinct_assessor_taxlots, 0),
# MAGIC         6
# MAGIC     ) AS assessor_match_rate_pct
# MAGIC
# MAGIC FROM metrics;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Inspect overview
# MAGIC -- Check totals, match rates and source counts against reconciliation evidence.
# MAGIC SELECT *
# MAGIC FROM workspace.property_gold.v_integration_overview;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Define match-status view
# MAGIC -- Group integration keys into three mutually exclusive categories; use for coverage chart.
# MAGIC CREATE OR REPLACE VIEW
# MAGIC workspace.property_gold.v_integration_status AS
# MAGIC
# MAGIC SELECT
# MAGIC     match_status,
# MAGIC     COUNT(*) AS taxlot_count
# MAGIC
# MAGIC FROM workspace.property_gold.property_integration
# MAGIC
# MAGIC GROUP BY match_status;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Define exception worklist
# MAGIC -- Filter unmatched keys and retain limited contextual fields for review; unmatched is not
# MAGIC -- automatically a defect.
# MAGIC CREATE OR REPLACE VIEW
# MAGIC workspace.property_gold.v_integration_exceptions AS
# MAGIC
# MAGIC SELECT
# MAGIC     taxlot_id,
# MAGIC     match_status,
# MAGIC     gis_record_count,
# MAGIC     assessor_record_count,
# MAGIC     city,
# MAGIC     zip_code
# MAGIC
# MAGIC FROM workspace.property_gold.property_integration
# MAGIC
# MAGIC WHERE match_status <> 'Matched';

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Inspect unmatched categories
# MAGIC -- Count the exception groups; reconcile to overview unmatched total.
# MAGIC SELECT
# MAGIC     match_status,
# MAGIC     COUNT(*) AS exception_count
# MAGIC
# MAGIC FROM workspace.property_gold.v_integration_exceptions
# MAGIC
# MAGIC GROUP BY match_status;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Define locality coverage
# MAGIC -- Restrict denominator to assessor-present keys, group missing city as NOT POPULATED; GIS-only
# MAGIC -- keys have no assessor city and are excluded.
# MAGIC CREATE OR REPLACE VIEW
# MAGIC workspace.property_gold.v_integration_by_city AS
# MAGIC
# MAGIC SELECT
# MAGIC     COALESCE(city, 'NOT POPULATED') AS city,
# MAGIC
# MAGIC     COUNT(*) AS assessor_taxlots,
# MAGIC
# MAGIC     COUNT_IF(match_status = 'Matched')
# MAGIC         AS matched_taxlots,
# MAGIC
# MAGIC     COUNT_IF(match_status = 'Assessor Only')
# MAGIC         AS unmatched_taxlots,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * COUNT_IF(match_status = 'Matched')
# MAGIC         / NULLIF(COUNT(*), 0),
# MAGIC         4
# MAGIC     ) AS match_rate_pct
# MAGIC
# MAGIC FROM workspace.property_gold.property_integration
# MAGIC
# MAGIC WHERE assessor_record_count > 0
# MAGIC
# MAGIC GROUP BY COALESCE(city, 'NOT POPULATED');

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Inspect locality coverage
# MAGIC -- Sort unmatched counts descending to target follow-up; compare volume and rates rather than rate
# MAGIC -- alone.
# MAGIC SELECT *
# MAGIC FROM workspace.property_gold.v_integration_by_city
# MAGIC ORDER BY unmatched_taxlots DESC;

# COMMAND ----------

