# Property Data Quality & Operations Platform

**Independent portfolio project | December 2026**

Databricks · PySpark · SQL · Delta Lake · Unity Catalog · AI/BI Dashboards

## Overview

This project demonstrates how public property records can be ingested, standardized, validated and reconciled across related sources. It is designed around an operational data team's need to understand coverage, preserve source lineage, identify exceptions and prioritize investigation—not to predict home values or certify county records.

## Results at a glance

| Metric | Result |
|---|---:|
| GIS feature records | 109,645 |
| Assessor extract records | 109,614 |
| Total source rows processed | 219,259 |
| Distinct integrated tax lot keys | 109,696 |
| Matched tax lot keys | 109,526 |
| GIS / assessor key match coverage | 99.925188% / 99.919718% |
| Unmatched keys (GIS only / assessor only) | 170 (82 / 88) |
| GIS rules / record-rule evaluations | 16 / 1,754,320 |
| GIS check pass rate | 99.995896% |
| GIS flagged objects / critical exceptions | 72 / 0 |
| Controlled rule-level tests | 17 of 17 passed |
| Locality aliases standardized | 11 rows |

Both source row populations and the integrated key population reconciled exactly. Match coverage is not a measure of confirmed property accuracy.

## Operational dashboards

### GIS quality overview

![Quality dashboard](images/quality_dashboard.png)

### Cross-source integration

![Integration dashboard](images/integration_dashboard.png)

Screenshots are assembled from the actual Databricks dashboard; selected property-level identifiers and ZIP values are obscured for public presentation.

## Key findings

- **Grain matters:** 109,645 GIS objects represent 109,608 distinct tax lot IDs. Thirty-four IDs appear on 71 GIS features; these were retained, not blindly deduplicated. The assessor extract has one row per tax lot key, not a verified financial-account grain.
- **Reconciliation:** 109,526 keys match; 82 are GIS-only and 88 assessor-only. Aggregating GIS features to tax lot grain before a full outer join prevents unintended row multiplication and preserves source row counts.
- **Investigation priority:** 78 of 88 assessor-only keys (88.6%) lack locality information. The unmatched rate is 78/8,004 (0.9745%) for missing locality versus 10/101,610 (0.00984%) for populated locality—approximately 99 times higher. This association is not causal evidence.
- **Reference data:** 11 rows with `BLK BTT RNCH` were mapped to `BLACK BUTTE RANCH` using a persistent mapping table and Delta MERGE; original values remain available.
- **Missingness:** MA, SA and NH are jointly missing for the same 285 assessor rows. Four retained fields are entirely unpopulated. Applicability and source semantics require further investigation.

## Architecture

```mermaid
flowchart TD
    A[GIS CSV] --> B[Bronze GIS]
    C[Assessor CSV] --> D[Bronze assessor: 15-field allowlist]
    B --> E[Silver GIS features]
    D --> F[Silver assessor tax lots]
    E --> G[16-rule GIS validation]
    G --> H[Gold rule metrics and exceptions]
    E --> I[Aggregate to tax lot grain]
    I --> J[Full outer join]
    F --> J
    J --> K[Gold integration table]
    L[Reference locality mapping] --> M[Standardized reporting views]
    K --> M
    H --> N[Quality dashboard]
    M --> O[Integration dashboard]
    G --> P[Persisted rule configuration]
    P --> Q[17 synthetic rule tests]
```

## Reproduction

1. Use Databricks Free Edition or a compatible Databricks workspace with serverless compute and Unity Catalog. The project uses the `workspace` catalog; adjust names if needed.
2. Obtain the GIS Taxlots and related GIS_ASSESSOR_ACCOUNT CSV extracts from the [Deschutes County open data portal](https://data.deschutes.org/) or [official feature service](https://services1.arcgis.com/znO8Hz1SuVVohYhZ/ArcGIS/rest/services/Taxlots/FeatureServer). Review reuse terms before downloading or redistributing. Source extracts are not included; results may differ with later snapshots.
3. Import the Databricks source notebooks into the workspace. Run in numeric order. Create the source volumes and upload one CSV per respective volume when prompted. Run the validation-rule persistence cell in notebook 05 before notebook 07. The notebooks contain Databricks-specific magic commands and are not ordinary standalone Python scripts.
4. Use a fresh project schema or review existing tables before rebuilding: guarded Bronze writes preserve existing snapshots, while derived outputs may be overwritten. Rebuild downstream outputs consistently after source changes.
5. Create AI/BI dashboard datasets using the Gold views described in [business requirements](docs/business_requirements.md).

## Documentation

- [Business requirements and reporting](docs/business_requirements.md)
- [Data dictionary](docs/data_dictionary.md)
- [Validation rules](docs/validation_rules.md)
- [Testing methodology](docs/testing_methodology.md)
- [AI-assisted development](docs/ai_usage.md)

## Limitations and governance

This is an independent learning project, not a county or Zillow production system. The rules are provisional analytical controls. Unmatched keys and repeated tax lots are review indicators, not confirmed defects. Source snapshot dates, root causes of unmatched keys, geographic measurement units and some assessor field definitions are not established. Tests cover rule predicates, including simulated frequency counts, not full integration or formal UAT. No scheduling, historical monitoring, production SLA or concurrent-write controls are implemented. No raw source CSVs or detailed addresses are distributed with this project.
