# Databricks notebook source
# MAGIC %md
# MAGIC ## Workspace initialization
# MAGIC
# MAGIC Prerequisite: access to a Databricks workspace with permission to create schemas. Creates
# MAGIC namespaces only; no source records are modified.

# COMMAND ----------

# Check notebook execution
# print runs on the Python driver; this confirms execution, not permissions or data access.
print("Property Data Quality Platform - Environment Ready")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Inspect session context
# MAGIC -- current_catalog and current_schema identify the default namespace; current_date records the
# MAGIC -- execution date.
# MAGIC SELECT
# MAGIC     current_catalog() AS catalog_name,
# MAGIC     current_schema() AS schema_name,
# MAGIC     current_date() AS run_date;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create architecture namespaces
# MAGIC -- IF NOT EXISTS makes repeated setup safe; schemas organize raw, standardized and reporting
# MAGIC -- objects.
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.property_bronze;
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.property_silver;
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.property_gold;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Verify namespaces
# MAGIC -- SHOW SCHEMAS lists available schemas; confirm all three layers are present.
# MAGIC SHOW SCHEMAS IN workspace;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Create reference namespace
# MAGIC -- Separate lookup tables from source records and reporting outputs.
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.property_reference;

# COMMAND ----------

