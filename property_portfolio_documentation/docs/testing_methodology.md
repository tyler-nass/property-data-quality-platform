# Testing methodology

## Verified controlled results
17 scenarios executed, 17 passed, 0 failed (100%). Results persisted in `workspace.property_gold.validation_test_results` and independently queried by status.

| Case | Expected flagged rules |
|---|---|
| T000 valid control | None |
| T001 missing object ID | DQ001 |
| T002 repeated object ID frequency | DQ002 |
| T003 missing tax lot | DQ003, DQ004 |
| T004 incorrect tax lot length | DQ004 |
| T005 repeated tax lot frequency | DQ005 |
| T006–T012 invalid identifier lengths | DQ006–DQ012 respectively |
| T013 missing map supplement | DQ013 |
| T014 negative area | DQ014 |
| T015 zero perimeter | DQ015 |
| T016 missing DIAL reference | DQ016 |

Expected and actual flagged-rule arrays are compared after sorting. Synthetic scenarios do not modify actual source records. Duplicate frequency scenarios inject counts rather than test upstream grouping and joining; missing-key scenarios isolate predicate behavior. These are not end-to-end integration tests or formal UAT.

## Reconciliation evidence
Source-to-Bronze and Bronze-to-Silver GIS counts both 109,645. Rule flags and exception rows both 72. Assessor source and retained rows both 109,614. Both distinct key partitions reconcile exactly; integrated keys are unique and summed source counts equal both input populations. Reference mapping retains 109,696 rows.
