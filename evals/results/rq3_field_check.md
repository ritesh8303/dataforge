# RQ3 field check + filtered short lists

- Sample jobs: 40 (LLM enriched: 40)
- Format / field present: **100%**
- Mean field accuracy vs human reading: **76%**

## Per-field accuracy

- **seniority**: 62%
- **visa_stance**: 92%
- **language**: 80%
- **work_mode**: 68%

## H4 (plain)

Format/JSON-like fields present on 100% of sample, but mean field accuracy vs human reading is only 76%. Valid structure is not the same as a correct field (H4).

## Filtered short lists (constraint queries)

On 8 constraint queries, mean nDCG@10: semantic-only=0.6417, human-field-filter+semantic=0.6465, model-field-filter+semantic=0.7902.

| Query | Cat | Full | Human-filter | Model-filter |
|---|---|---:|---:|---:|
| `final_seniority_01` | seniority | 0.825 | 0.289 | 0.858 |
| `final_seniority_02` | seniority | 0.841 | 0.994 | 0.873 |
| `final_seniority_03` | seniority | 0.592 | 0.897 | 0.664 |
| `final_seniority_04` | seniority | 0.311 | 0.185 | 0.951 |
| `final_seniority_05` | seniority | 0.680 | 0.897 | 0.740 |
| `final_seniority_06` | seniority | 0.385 | 0.811 | 0.573 |
| `final_seniority_07` | seniority | 0.700 | 0.106 | 0.736 |
| `final_seniority_08` | seniority | 0.798 | 0.992 | 0.926 |

## Example

- Query `final_seniority_01` (seniority)
- Full semantic nDCG@10: 0.8253
- After human field filter: 0.2887
- After model field filter: 0.858
- Top5 full: ['sem_sumup_performance-marketing-working-student-talent-acquisition_berlin-germany', 'sem_sonymusicentertainment_werkstudent-praktikant-legal-business-affairs_europe-berlin', 'sem_databricks_software-engineering-intern-2027-start-berlin_berlin-germany', 'sem_mayer-beschl-ge_teamleitung-data-analytics_at-at323', 'sem_hellofresh_werkstudent-rezeptmanagement-all-genders_berlin-berlin-germany']
- Top5 human-filter: ['sem_sumup_performance-marketing-working-student-talent-acquisition_berlin-germany']
- Top5 model-filter: ['sem_sumup_performance-marketing-working-student-talent-acquisition_berlin-germany', 'sem_sonymusicentertainment_werkstudent-praktikant-legal-business-affairs_europe-berlin', 'sem_hellofresh_werkstudent-rezeptmanagement-all-genders_berlin-berlin-germany']
