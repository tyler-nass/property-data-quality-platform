# Databricks notebook source
# MAGIC %md
# MAGIC # Property Data Quality & Operations Platform
# MAGIC
# MAGIC ## 10 - Reference Data Management
# MAGIC
# MAGIC ### Business Objective
# MAGIC Standardize known variations in locality names
# MAGIC while preserving original source values.
# MAGIC
# MAGIC ### Governance
# MAGIC - Preserve original locality names.
# MAGIC - Document the rationale for each mapping.
# MAGIC - Use evidence-supported transformations.
# MAGIC - Do not automatically apply fuzzy matching.
# MAGIC - Maintain traceability to source records.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Controlled locality reference
# MAGIC
# MAGIC Maintain exact mappings separately from the original city value; avoid speculative fuzzy
# MAGIC matches.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create governed mapping table
# MAGIC -- Delta lookup stores source value, canonical label, rationale and evidence description separately
# MAGIC -- from property facts. No uniqueness constraint is declared.
# MAGIC CREATE TABLE IF NOT EXISTS
# MAGIC workspace.property_reference.city_mapping (
# MAGIC     source_city STRING,
# MAGIC     standardized_city STRING,
# MAGIC     mapping_reason STRING,
# MAGIC     evidence_source STRING
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Upsert documented abbreviation
# MAGIC -- MERGE updates an existing exact key or inserts it; avoids repeated inserts on normal reruns.
# MAGIC -- Evidence_source records a description, not independently verified evidence or formal approval.
# MAGIC MERGE INTO workspace.property_reference.city_mapping AS target
# MAGIC
# MAGIC USING (
# MAGIC     SELECT
# MAGIC         'BLK BTT RNCH' AS source_city,
# MAGIC         'BLACK BUTTE RANCH' AS standardized_city,
# MAGIC         'Documented locality abbreviation' AS mapping_reason,
# MAGIC         'Deschutes County public permit and GIS records'
# MAGIC             AS evidence_source
# MAGIC ) AS source
# MAGIC
# MAGIC ON target.source_city = source.source_city
# MAGIC
# MAGIC WHEN MATCHED THEN UPDATE SET *
# MAGIC
# MAGIC WHEN NOT MATCHED THEN INSERT *;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Apply mapping without modifying source
# MAGIC -- LEFT JOIN retains properties, COALESCE falls back to original city; flag mapped versus
# MAGIC -- unchanged. A duplicate lookup key could multiply rows.
# MAGIC CREATE OR REPLACE VIEW
# MAGIC workspace.property_gold.v_property_integration_standardized AS
# MAGIC
# MAGIC SELECT
# MAGIC     p.*,
# MAGIC
# MAGIC     COALESCE(
# MAGIC         m.standardized_city,
# MAGIC         p.city
# MAGIC     ) AS city_standardized,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN m.source_city IS NOT NULL
# MAGIC         THEN 'STANDARDIZED'
# MAGIC         ELSE 'UNCHANGED'
# MAGIC     END AS city_mapping_status
# MAGIC
# MAGIC FROM workspace.property_gold.property_integration p
# MAGIC
# MAGIC LEFT JOIN workspace.property_reference.city_mapping m
# MAGIC     ON p.city = m.source_city;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Mapping verification and reporting
# MAGIC
# MAGIC Inspect mapped rows, confirm row preservation and publish standardized locality aggregates.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Inspect mapping impact
# MAGIC -- Group mapped old/new labels and count keys; use to verify expected impact rather than changing
# MAGIC -- raw values.
# MAGIC SELECT
# MAGIC     city AS original_city,
# MAGIC     city_standardized,
# MAGIC     city_mapping_status,
# MAGIC     COUNT(*) AS taxlot_count
# MAGIC
# MAGIC FROM workspace.property_gold.v_property_integration_standardized
# MAGIC
# MAGIC WHERE city_mapping_status = 'STANDARDIZED'
# MAGIC
# MAGIC GROUP BY
# MAGIC     city,
# MAGIC     city_standardized,
# MAGIC     city_mapping_status;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Reconcile row preservation
# MAGIC -- Compare base and standardized view counts; CASE reports PASS/FAIL but does not abort execution.
# MAGIC -- Production should enforce unique mapping keys and fail the pipeline on mismatch.
# MAGIC SELECT
# MAGIC
# MAGIC     (SELECT COUNT(*)
# MAGIC      FROM workspace.property_gold.property_integration)
# MAGIC         AS original_records,
# MAGIC
# MAGIC     (SELECT COUNT(*)
# MAGIC      FROM workspace.property_gold.v_property_integration_standardized)
# MAGIC         AS standardized_records,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN
# MAGIC             (SELECT COUNT(*)
# MAGIC              FROM workspace.property_gold.property_integration)
# MAGIC             =
# MAGIC             (SELECT COUNT(*)
# MAGIC              FROM workspace.property_gold.v_property_integration_standardized)
# MAGIC         THEN 'PASS'
# MAGIC         ELSE 'FAIL'
# MAGIC     END AS reconciliation_status;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Update city reporting view
# MAGIC -- Replace prior locality aggregation with standardized city; still restrict to assessor-present
# MAGIC -- keys and preserve missing category.
# MAGIC CREATE OR REPLACE VIEW
# MAGIC workspace.property_gold.v_integration_by_city AS
# MAGIC
# MAGIC SELECT
# MAGIC     COALESCE(
# MAGIC         city_standardized,
# MAGIC         'NOT POPULATED'
# MAGIC     ) AS city,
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
# MAGIC FROM workspace.property_gold.v_property_integration_standardized
# MAGIC
# MAGIC WHERE assessor_record_count > 0
# MAGIC
# MAGIC GROUP BY COALESCE(
# MAGIC     city_standardized,
# MAGIC     'NOT POPULATED'
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Inspect standardized aggregation
# MAGIC -- Sort by assessor key volume; compare mapped counts and coverage with the pre-mapping view.
# MAGIC SELECT *
# MAGIC FROM workspace.property_gold.v_integration_by_city
# MAGIC ORDER BY assessor_taxlots DESC;

# COMMAND ----------

