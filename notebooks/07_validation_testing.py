# Databricks notebook source
# MAGIC %md
# MAGIC # Property Data Quality & Operations Platform
# MAGIC
# MAGIC ## 07 - Controlled Validation Testing
# MAGIC
# MAGIC ### Business Objective
# MAGIC Verify that the data quality framework correctly
# MAGIC identifies deliberately introduced data exceptions.
# MAGIC
# MAGIC ### Testing Methodology
# MAGIC - Generate synthetic test records.
# MAGIC - Define expected validation outcomes.
# MAGIC - Execute existing validation rules.
# MAGIC - Compare expected and actual results.
# MAGIC - Document discrepancies.
# MAGIC
# MAGIC ### Acceptance Criteria
# MAGIC All controlled test scenarios must produce
# MAGIC their expected validation outcomes.
# MAGIC
# MAGIC ### Data Governance
# MAGIC Synthetic testing must not modify actual
# MAGIC county property records or production tables.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Controlled fixtures
# MAGIC
# MAGIC Use synthetic records and existing predicates; no changes to source property rows.

# COMMAND ----------

# Load saved rules
# collect transfers the small rule catalog to the driver; collect is limited to the small
# configuration table.
from pyspark.sql import functions as F

df_rules = spark.table(
    "workspace.property_gold.validation_rules"
)

rules = df_rules.orderBy("rule_id").collect()

print(f"Validation rules loaded: {len(rules)}")

# COMMAND ----------

# Define valid synthetic control
# Dictionary supplies known-good fields and precomputed frequency counts; it does not represent a
# real property.
baseline = {
    "object_id": 1,
    "taxlot_id": "171221AA13100",
    "township": "17",
    "range": "12",
    "section": "21",
    "quarter": "A",
    "sixteenth": "A",
    "parcel": "13100",
    "map_supplement": "0",
    "map_number": "171221AA000",
    "dial_reference": "synthetic_reference",
    "shape_area": 10000.0,
    "shape_length": 400.0,
    "object_count": 1,
    "taxlot_count": 1
}

print("Synthetic baseline record configured.")

# COMMAND ----------

# Define expected scenarios
# Each tuple overrides baseline fields and names expected failing rule IDs; a valid control checks
# false positives. Frequency tests inject counts rather than execute grouping joins.
test_cases = [

    ("T000", "Valid control", {}, []),

    ("T001", "Missing object ID",
     {"object_id": None}, ["DQ001"]),

    ("T002", "Repeated object ID",
     {"object_count": 2}, ["DQ002"]),

    ("T003", "Missing tax lot",
     {"taxlot_id": None}, ["DQ003", "DQ004"]),

    ("T004", "Incorrect tax lot length",
     {"taxlot_id": "123"}, ["DQ004"]),

    ("T005", "Repeated tax lot",
     {"taxlot_count": 2}, ["DQ005"]),

    ("T006", "Incorrect township length",
     {"township": "1"}, ["DQ006"]),

    ("T007", "Incorrect range length",
     {"range": "123"}, ["DQ007"]),

    ("T008", "Incorrect section length",
     {"section": "1"}, ["DQ008"]),

    ("T009", "Incorrect quarter length",
     {"quarter": "AB"}, ["DQ009"]),

    ("T010", "Incorrect sixteenth length",
     {"sixteenth": "AB"}, ["DQ010"]),

    ("T011", "Incorrect parcel length",
     {"parcel": "123"}, ["DQ011"]),

    ("T012", "Incorrect map number length",
     {"map_number": "123"}, ["DQ012"]),

    ("T013", "Missing map supplement",
     {"map_supplement": None}, ["DQ013"]),

    ("T014", "Negative shape area",
     {"shape_area": -100.0}, ["DQ014"]),

    ("T015", "Zero shape length",
     {"shape_length": 0.0}, ["DQ015"]),

    ("T016", "Missing DIAL reference",
     {"dial_reference": None}, ["DQ016"])
]

print(f"Test scenarios configured: {len(test_cases)}")

# COMMAND ----------

# Generate synthetic rows
# Copy baseline before updating so each test is independent; createDataFrame infers a schema from
# the small fixture collection.
test_records = []

for test_id, description, changes, expected in test_cases:

    record = baseline.copy()
    record.update(changes)

    record["test_id"] = test_id
    record["test_description"] = description
    record["expected_rules"] = expected

    test_records.append(record)

df_test = spark.createDataFrame(test_records)

print(f"Synthetic records created: {df_test.count()}")

display(df_test)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Compare and persist evidence
# MAGIC
# MAGIC Require exact expected-versus-actual rule sets and retain test results in a dedicated Gold
# MAGIC table.

# COMMAND ----------

# Compare expected versus actual
# Reuse persisted predicates, coalesce unknown to false, filter null rule IDs and sort arrays
# before equality so ordering does not affect verdict.
test_expressions = [

    F.when(
        ~F.coalesce(
            F.expr(rule["validation_condition"]),
            F.lit(False)
        ),
        F.lit(rule["rule_id"])
    )

    for rule in rules
]

df_test_results = (

    df_test

    .withColumn(
        "actual_rules",
        F.filter(
            F.array(*test_expressions),
            lambda x: x.isNotNull()
        )
    )

    .withColumn(
        "test_status",

        F.when(
            F.array_sort(F.col("expected_rules")) ==
            F.array_sort(F.col("actual_rules")),
            "PASS"
        ).otherwise("FAIL")
    )

)

display(
    df_test_results.select(
        "test_id",
        "test_description",
        "expected_rules",
        "actual_rules",
        "test_status"
    ).orderBy("test_id")
)

# COMMAND ----------

# Summarize and enforce acceptance
# Count PASS/FAIL, calculate percentage and assert no failures; this validates selected
# predicates, not full end-to-end ingestion or formal business UAT.
df_test_summary = df_test_results.agg(

    F.count("*").alias("total_tests"),

    F.sum(
        F.when(
            F.col("test_status") == "PASS", 1
        ).otherwise(0)
    ).alias("tests_passed"),

    F.sum(
        F.when(
            F.col("test_status") == "FAIL", 1
        ).otherwise(0)
    ).alias("tests_failed")

).withColumn(

    "test_pass_rate_pct",

    F.round(
        F.col("tests_passed") /
        F.col("total_tests") * 100,
        2
    )

)

display(df_test_summary)

failed_tests = (
    df_test_results
    .filter(F.col("test_status") == "FAIL")
    .count()
)

assert failed_tests == 0, (
    "Controlled validation testing failed."
)

print("PASS: All controlled test scenarios passed.")

# COMMAND ----------

# Persist test evidence
# Select test ID, description, expected and actual rules and status; overwrite only dedicated Gold
# test results, not source records.
(
    df_test_results.select(
        "test_id",
        "test_description",
        "expected_rules",
        "actual_rules",
        "test_status"
    )

    .withColumn(
        "test_timestamp",
        F.current_timestamp()
    )

    .write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(
        "workspace.property_gold.validation_test_results"
    )
)

print("Controlled test results saved.")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Inspect persisted results
# MAGIC -- SQL COUNT_IF counts results per status and computes the test pass rate; distinguish scenario
# MAGIC -- pass rate from source quality pass rate.
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_tests,
# MAGIC     COUNT_IF(test_status = 'PASS') AS tests_passed,
# MAGIC     COUNT_IF(test_status = 'FAIL') AS tests_failed,
# MAGIC     ROUND(
# MAGIC         100.0 * COUNT_IF(test_status = 'PASS')
# MAGIC         / NULLIF(COUNT(*), 0),
# MAGIC         2
# MAGIC     ) AS test_pass_rate_pct
# MAGIC FROM workspace.property_gold.validation_test_results;

# COMMAND ----------

