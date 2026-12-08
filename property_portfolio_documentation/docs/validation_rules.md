# GIS validation rules

All rules evaluate 109,645 GIS records. Null predicate outcomes are treated as flagged. Length rules reflect observed patterns, not official county requirements.

| Rule | Dimension | Severity | Predicate intent | Flagged |
|---|---|---|---|---:|
| DQ001 | Completeness | Critical | Object ID populated | 0 |
| DQ002 | Uniqueness | Critical | Object ID frequency = 1 | 0 |
| DQ003 | Completeness | Critical | Tax lot populated | 0 |
| DQ004 | Validity | Warning | Tax lot length = 13 | 0 |
| DQ005 | Uniqueness | Warning | Tax lot frequency = 1 | 71 |
| DQ006 | Validity | Warning | Township length = 2 | 0 |
| DQ007 | Validity | Warning | Range length = 2 | 0 |
| DQ008 | Validity | Warning | Section length = 2 | 0 |
| DQ009 | Validity | Warning | Quarter length = 1 | 0 |
| DQ010 | Validity | Warning | Sixteenth length = 1 | 0 |
| DQ011 | Validity | Warning | Parcel length = 5 | 0 |
| DQ012 | Validity | Warning | Map number length = 11 | 0 |
| DQ013 | Completeness | Informational | Map supplement populated | 1 |
| DQ014 | Validity | Critical | Area finite and positive | 0 |
| DQ015 | Validity | Critical | Perimeter finite and positive | 0 |
| DQ016 | Completeness | Warning | DIAL reference populated | 0 |

Total: 1,754,320 checks, 1,754,248 passed, 72 flagged rule evaluations across 72 distinct objects. Fourteen rules had no flags. DQ005 and DQ013 are review indicators, not confirmed defects. Rule configuration is persisted in `workspace.property_gold.validation_rules`.
