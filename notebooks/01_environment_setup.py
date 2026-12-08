# Databricks notebook source
print("Property Data Quality Platform - Environment Ready")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     current_catalog() AS catalog_name,
# MAGIC     current_schema() AS schema_name,
# MAGIC     current_date() AS run_date;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.property_bronze;
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.property_silver;
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.property_gold;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW SCHEMAS IN workspace;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.property_reference;

# COMMAND ----------

