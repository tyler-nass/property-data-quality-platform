# Business requirements

## Purpose and audience
Operational analysts need reliable source volumes, transparent matching coverage and actionable exceptions. The project separates GIS feature grain from tax lot grain and avoids assuming that repeated identifiers are defects.

| Requirement | Acceptance evidence |
|---|---|
| Preserve source row populations | GIS 109,645; assessor 109,614; exact count reconciliation |
| Minimize unnecessary assessor attributes | 15 of 22 source fields retained; seven excluded; all rows retained |
| Profile and validate GIS data | 16 rules, 1,754,320 evaluations, 72 flagged objects |
| Prevent join multiplication | 109,696 unique integrated keys; both original row counts accounted for |
| Report unmatched keys separately | 82 GIS-only, 88 assessor-only |
| Preserve locality lineage | Original and standardized values; 11 mapped rows; 109,696 rows retained |
| Verify rule behavior | 17 synthetic scenarios passed |

## Reporting datasets

Quality page: `workspace.property_gold.v_quality_overview`, `v_exceptions_by_severity`, `v_rule_status`, `data_quality_metrics`, `v_repeated_taxlots`.

Integration page: `workspace.property_gold.v_integration_overview`, `v_integration_status` (unmatched only for chart), `v_integration_by_city` (assessor population only), `v_property_integration_standardized` (unmatched only for detail). Locality exceptions chart filters `v_integration_by_city` to unmatched_taxlots > 0.

Match rates use distinct non-null keys on each respective source. Rule pass rate uses all record-rule evaluations, not distinct properties. Missing locality on GIS-only keys is not an assessor completeness finding because no assessor row exists. No root-cause conclusions are implied.
