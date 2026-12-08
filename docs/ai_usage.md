# AI-Assisted Development & Responsible AI Usage

## Development Approach

This independent portfolio project was developed using a human-directed, AI-assisted development approach. ChatGPT was used extensively as a technical learning partner, development collaborator, and documentation resource.

The objective was to apply established professional experience in business intelligence, data integration, operational analytics, and data quality management while developing hands-on familiarity with Databricks, PySpark, Delta Lake, and modern analytics architecture.

Rather than treating AI-generated code as inherently correct, development followed an iterative process of requirements definition, implementation, execution, validation, troubleshooting, and refinement.

## How Generative AI Was Used

AI assistance included:

- Architecture planning and Medallion Architecture implementation.
- Generation and explanation of Python, PySpark, and SQL code.
- Development of configuration-driven data quality rules.
- Design of synthetic test scenarios and expected outcomes.
- Troubleshooting Databricks runtime and session-related errors.
- Exploration of data grain, relationship cardinality, and integration strategies.
- Dashboard design recommendations and analytical interpretation.
- Technical documentation and portfolio presentation.

Substantial portions of the implementation code were AI-generated and subsequently executed, evaluated, and refined within Databricks.

## Human Oversight and Contributions

The project owner remained responsible for business requirements, implementation decisions, execution, interpretation, and acceptance of analytical outputs.

Human contributions included:

- Selecting relevant public datasets and defining the operational use case.
- Applying established professional knowledge of ETL, data quality, reconciliation, and business intelligence.
- Executing notebooks and inspecting actual data processing results.
- Investigating discrepancies and challenging assumptions about source records.
- Providing local domain knowledge to identify locality naming inconsistencies.
- Building and refining both operational dashboards.
- Evaluating data governance requirements and appropriate reporting limitations.

AI-generated recommendations were assessed against actual source data and observed results rather than accepted solely on the basis of generated explanations.

## Validation and Quality Assurance

The project incorporates measurable verification controls:

| Validation activity | Result |
|---|---:|
| Source records processed | 219,259 |
| Automated GIS validation rules | 16 |
| Record-level validation checks | 1,754,320 |
| Controlled rule-level test scenarios | 17 |
| Controlled tests passed | 17 |
| Critical GIS validation exceptions | 0 |
| Source record reconciliation | 100% |

Additional verification included identifier uniqueness, join cardinality, cross-source matching, exception reconciliation, and source record preservation following locality standardization.

Controlled testing validates the defined rule behavior but does not constitute comprehensive production integration testing, formal user acceptance testing, or certification of the underlying county data.

## Relationship to AI-Assisted Coding

The development process shares characteristics with emerging natural-language coding practices, sometimes referred to as vibe coding, particularly through the use of conversational prompts to generate and refine code.

However, the project emphasizes structured business requirements, deliberate data architecture, measurable acceptance criteria, documented assumptions, reproducible transformations, and human oversight.

The intended approach is best described as AI-assisted analytics engineering, with generative AI serving as a development accelerator rather than a substitute for analytical judgment or accountability.

## Responsible AI and Professional Development

During the project development period, the project owner completed the following Anthropic Academy courses:

- **Claude 101** — December 2, 2026
- **AI Fluency: Framework and foundations** — December 3, 2026

These course completions complement the project's emphasis on effective AI delegation, communication of requirements, critical evaluation of outputs, and responsible human oversight.

The credentials represent completed professional development coursework rather than formal AI engineering or architect certifications.

ChatGPT was the primary AI development collaborator for this project. Completion of Anthropic coursework does not imply that Claude was used to generate the implementation.

## Data Governance and Limitations

The project uses publicly available county GIS and assessor data.

Raw source extracts, credentials, and unnecessary address-level information are excluded from the public repository. Source values are preserved for traceability, and transformations are documented.

AI-generated suggestions are not authoritative county business definitions. Identified exceptions represent opportunities for investigation rather than confirmed source-data defects.

The project is an independent learning and portfolio initiative and is not an official production system or data quality assessment of Deschutes County.

Additional technical review, security assessment, production testing, and governance approval would be required before adapting this implementation for enterprise use.
