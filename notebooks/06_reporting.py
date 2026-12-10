# Databricks notebook source
# MAGIC %md
# MAGIC # Property Data Quality & Operations Platform
# MAGIC
# MAGIC ## 06 - Operational Reporting
# MAGIC
# MAGIC ### Business Objective
# MAGIC Provide operational stakeholders with a centralized
# MAGIC view of property data quality, validation outcomes,
# MAGIC and exceptions requiring investigation.
# MAGIC
# MAGIC ### Reporting Requirements
# MAGIC - Source record volume
# MAGIC - Distinct tax lot identifiers
# MAGIC - Automated validation outcomes
# MAGIC - Record-level exception counts
# MAGIC - Critical exception monitoring
# MAGIC - Pipeline reconciliation
# MAGIC
# MAGIC ### Design Principles
# MAGIC Distinguish flagged records from confirmed defects.
# MAGIC Report absolute counts alongside percentages.
# MAGIC Preserve source data and provide traceability.
# MAGIC Avoid presenting unverified geographic measurements
# MAGIC as business-ready property area statistics.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dashboard view contracts
# MAGIC
# MAGIC Views expose current quality metrics and reconciliation outcomes. Distinguish rule failures
# MAGIC from distinct affected objects.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Build quality overview view
# MAGIC -- Four one-row CTEs aggregate quality, Silver, exceptions and Bronze; CROSS JOIN combines them
# MAGIC -- without row multiplication because each is scalar. CASE checks reconciliation and NULLIF
# MAGIC -- prevents zero denominator. COUNT DISTINCT ignores null IDs.
# MAGIC CREATE OR REPLACE VIEW
# MAGIC workspace.property_gold.v_quality_overview AS
# MAGIC
# MAGIC WITH quality AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         MAX(total_records) AS records_evaluated,
# MAGIC         COUNT(*) AS rules_evaluated,
# MAGIC         SUM(total_records) AS total_checks,
# MAGIC         SUM(passed_records) AS checks_passed,
# MAGIC         SUM(flagged_records) AS total_exceptions,
# MAGIC
# MAGIC         SUM(
# MAGIC             CASE WHEN severity = 'Critical'
# MAGIC             THEN flagged_records ELSE 0 END
# MAGIC         ) AS critical_exceptions,
# MAGIC
# MAGIC         SUM(
# MAGIC             CASE WHEN status = 'PASS'
# MAGIC             THEN 1 ELSE 0 END
# MAGIC         ) AS rules_passed,
# MAGIC
# MAGIC         SUM(
# MAGIC             CASE WHEN status = 'REVIEW'
# MAGIC             THEN 1 ELSE 0 END
# MAGIC         ) AS rules_requiring_review,
# MAGIC
# MAGIC         ROUND(
# MAGIC             100.0 * SUM(passed_records)
# MAGIC             / NULLIF(SUM(total_records), 0),
# MAGIC             6
# MAGIC         ) AS check_pass_rate_pct
# MAGIC
# MAGIC     FROM workspace.property_gold.data_quality_metrics
# MAGIC
# MAGIC ),
# MAGIC
# MAGIC properties AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         COUNT(*) AS silver_records,
# MAGIC         COUNT(DISTINCT taxlot_id) AS distinct_taxlots,
# MAGIC         COUNT(DISTINCT object_id) AS distinct_objects
# MAGIC
# MAGIC     FROM workspace.property_silver.taxlots
# MAGIC
# MAGIC ),
# MAGIC
# MAGIC exceptions AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         COUNT(*) AS exception_rows,
# MAGIC         COUNT(DISTINCT object_id) AS flagged_records
# MAGIC
# MAGIC     FROM workspace.property_gold.validation_exceptions
# MAGIC
# MAGIC ),
# MAGIC
# MAGIC bronze AS (
# MAGIC
# MAGIC     SELECT COUNT(*) AS bronze_records
# MAGIC     FROM workspace.property_bronze.taxlots_raw
# MAGIC
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     q.*,
# MAGIC     p.*,
# MAGIC     e.*,
# MAGIC     b.bronze_records,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN b.bronze_records = p.silver_records
# MAGIC         AND p.silver_records = q.records_evaluated
# MAGIC         THEN 'PASS'
# MAGIC         ELSE 'FAIL'
# MAGIC     END AS bronze_silver_quality_reconciliation,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN q.total_exceptions = e.exception_rows
# MAGIC         THEN 'PASS'
# MAGIC         ELSE 'FAIL'
# MAGIC     END AS exception_reconciliation
# MAGIC
# MAGIC FROM quality q
# MAGIC CROSS JOIN properties p
# MAGIC CROSS JOIN exceptions e
# MAGIC CROSS JOIN bronze b;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Inspect overview
# MAGIC -- SELECT from the view to verify KPI values and reconciliation flags before dashboard use.
# MAGIC SELECT *
# MAGIC FROM workspace.property_gold.v_quality_overview;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Build severity summary
# MAGIC -- Aggregate rule counts and failure occurrences by severity to prioritize investigation; not
# MAGIC -- unique impacted properties.
# MAGIC CREATE OR REPLACE VIEW
# MAGIC workspace.property_gold.v_exceptions_by_severity AS
# MAGIC
# MAGIC SELECT
# MAGIC     severity,
# MAGIC     COUNT(*) AS rules_evaluated,
# MAGIC     SUM(flagged_records) AS total_exceptions,
# MAGIC
# MAGIC     SUM(
# MAGIC         CASE WHEN status = 'REVIEW'
# MAGIC         THEN 1 ELSE 0 END
# MAGIC     ) AS rules_requiring_review
# MAGIC
# MAGIC FROM workspace.property_gold.data_quality_metrics
# MAGIC
# MAGIC GROUP BY severity;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Inspect severity output
# MAGIC -- Verify categories and totals before visualization.
# MAGIC SELECT *
# MAGIC FROM workspace.property_gold.v_exceptions_by_severity;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Build rule-status summary
# MAGIC -- Count rules by PASS/REVIEW; a single flag can make an entire rule REVIEW.
# MAGIC CREATE OR REPLACE VIEW
# MAGIC workspace.property_gold.v_rule_status AS
# MAGIC
# MAGIC SELECT
# MAGIC     status,
# MAGIC     COUNT(*) AS rule_count
# MAGIC
# MAGIC FROM workspace.property_gold.data_quality_metrics
# MAGIC
# MAGIC GROUP BY status;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Inspect rule status
# MAGIC -- Check that totals equal configured rules.
# MAGIC SELECT *
# MAGIC FROM workspace.property_gold.v_rule_status;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Build repeated-key view
# MAGIC -- GROUP BY/HAVING identifies multi-feature keys; area ratio compares largest to smallest
# MAGIC -- measurement, not validated parcel area.
# MAGIC CREATE OR REPLACE VIEW
# MAGIC workspace.property_gold.v_repeated_taxlots AS
# MAGIC
# MAGIC SELECT
# MAGIC     taxlot_id,
# MAGIC     COUNT(*) AS record_count,
# MAGIC     COUNT(DISTINCT object_id) AS unique_objects,
# MAGIC     COUNT(DISTINCT map_number) AS unique_maps,
# MAGIC     MIN(shape_area) AS minimum_area,
# MAGIC     MAX(shape_area) AS maximum_area,
# MAGIC
# MAGIC     ROUND(
# MAGIC         MAX(shape_area) /
# MAGIC         NULLIF(MIN(shape_area), 0),
# MAGIC         2
# MAGIC     ) AS area_ratio
# MAGIC
# MAGIC FROM workspace.property_silver.taxlots
# MAGIC
# MAGIC GROUP BY taxlot_id
# MAGIC
# MAGIC HAVING COUNT(*) > 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Inspect repeated keys
# MAGIC -- Sort highest ratios first for triage; no confirmed defect inferred.
# MAGIC SELECT *
# MAGIC FROM workspace.property_gold.v_repeated_taxlots
# MAGIC ORDER BY area_ratio DESC;

# COMMAND ----------

