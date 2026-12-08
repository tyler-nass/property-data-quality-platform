# Data dictionary

## Sources and grain
GIS Taxlots: 109,645 rows, unique OBJECTID within this extract; TAXLOT is not unique. Assessor extract: 109,614 rows, unique TaxLot within this extract; no separate account identifier established. Integration: one row per distinct non-null tax lot key in either source (109,696 rows).

## GIS Silver fields

| Source | Silver | Type / meaning |
|---|---|---|
| OBJECTID | object_id | BIGINT; GIS feature identifier |
| TAXLOT | taxlot_id | STRING; tax lot key |
| TOWNSHIP | township | STRING; geographic designation |
| RANGE | range | STRING; geographic designation |
| SECTION | section | STRING; geographic designation |
| QUARTER | quarter | STRING; subdivision designation |
| SIXTEENTH | sixteenth | STRING; subdivision designation |
| PARCEL | parcel | STRING; parcel designation |
| MAPSUP | map_supplement | STRING; supplemental map designation (provisional interpretation) |
| MAPNUMBER | map_number | STRING; map identifier |
| DIAL | dial_reference | STRING; property reference |
| Shape__Area | shape_area | DOUBLE; polygon area, units unconfirmed |
| Shape__Length | shape_length | DOUBLE; polygon perimeter, units unconfirmed |

## Assessor Silver fields
All retained fields are strings. Blank values become null; city is trimmed and uppercased.

| Source | Silver |
|---|---|
| TaxLot | taxlot_id |
| City | city |
| State | state |
| Zip | zip_code |
| Subdiv_Code | subdivision_code |
| Subdivision | subdivision |
| Block | block |
| Lot | lot |
| MA | ma |
| SA | sa |
| Percent_Good | percent_good |
| LegalLot | legal_lot |
| UGB | ugb |
| FirePatrol | fire_patrol |
| NH | nh |

Official meanings of several assessor attributes are not confirmed; no inferred business interpretations are used in validation. State, Subdiv_Code, Percent_Good and UGB are entirely unpopulated in this extract. Seven source fields excluded by allowlist, including address detail; the additional seventh excluded field was not identified in the supplied field list.

## Integration and reference fields
`gis_record_count`, `unique_gis_objects`, `unique_map_numbers`: GIS counts aggregated at tax lot grain. `assessor_record_count`: 0 or 1. `match_status`: Matched, GIS Only, Assessor Only. `multiple_gis_features`: GIS record count > 1. `city_standardized`: mapped locality or original normalized city. `city_mapping_status`: STANDARDIZED or UNCHANGED. Reference table contains source_city, standardized_city, mapping_reason and evidence_source.
