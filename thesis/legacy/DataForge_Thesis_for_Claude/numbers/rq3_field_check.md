# RQ3 field check + filtered short lists

- Sample jobs: 40 (LLM enriched: 40)
- Format / field present: **100%**
- Mean field accuracy vs human reading: **77%**

## Per-field accuracy

- **seniority**: 52%
- **visa_stance**: 82%
- **language**: 78%
- **location**: 95%
- **work_mode**: 70%

## H4 (plain)

Format/JSON-like fields present on 100% of sample, but mean field accuracy vs human reading is only 77% (seniority/language/location/visa). Valid structure is not the same as a correct field (H4).

## Filtered short lists (constraint queries)

On 8 constraint queries (balanced across seniority/language/location/visa), mean nDCG@10: semantic-only=0.4509, human-field-filter+semantic=0.5707, model-field-filter+semantic=0.5535.

| Query | Cat | Full | Human-filter | Model-filter |
|---|---|---:|---:|---:|
| `final_seniority_01` | seniority | 0.980 | 1.000 | 1.000 |
| `final_seniority_02` | seniority | 0.762 | 0.870 | 0.870 |
| `final_language_01` | language | 0.220 | 0.473 | 0.468 |
| `final_language_02` | language | 0.252 | 0.290 | 0.648 |
| `final_location_01` | location | 0.569 | 0.637 | 0.637 |
| `final_location_02` | location | 0.668 | 1.000 | 0.805 |
| `final_visa_01` | visa | 0.156 | 0.296 | 0.000 |
| `final_visa_02` | visa | 0.000 | 0.000 | 0.000 |

## Example

- Query `final_seniority_02` (seniority)
- Full semantic nDCG@10: 0.7622
- After human field filter: 0.8704
- After model field filter: 0.8704
- Top5 full: ['sem_doctolib-gh_medical-data-intern-x-f-m_berlin-berlin-germany', 'sem_databricks_software-engineering-intern-2027-start-berlin_berlin-germany', 'sem_celonis_intern-deployment-engineer-data-ai_munich-germany', 'sem_apaleo_senior-software-engineer-net_munich-bavaria-germany', 'sem_getyourguide_senior-software-engineer-backend-focused_berlin']
- Top5 human-filter: ['sem_doctolib-gh_medical-data-intern-x-f-m_berlin-berlin-germany', 'sem_databricks_software-engineering-intern-2027-start-berlin_berlin-germany', 'sem_celonis_intern-deployment-engineer-data-ai_munich-germany', 'sem_palantir-lever_software-engineer-internship-query-engines_london-united-kingdom', 'sem_migros-bank_ai-plattformengineer_ch-ch040']
- Top5 model-filter: ['sem_doctolib-gh_medical-data-intern-x-f-m_berlin-berlin-germany', 'sem_databricks_software-engineering-intern-2027-start-berlin_berlin-germany', 'sem_celonis_intern-deployment-engineer-data-ai_munich-germany', 'sem_palantir-lever_software-engineer-internship-query-engines_london-united-kingdom', 'sem_migros-bank_ai-plattformengineer_ch-ch040']
