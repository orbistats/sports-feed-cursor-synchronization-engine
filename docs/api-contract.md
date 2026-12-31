# API contract and assumptions
## From public Orbistats material
| Item | Value |
|---|---|
| Pull | `GET /api/customer/provider-data` |
| Ping | `GET /api/customer/ping` |
| Auth | `X-Customer-Key` |
| Query | `since`, `limit`, optional `sourceName` |
| Envelope | `messages`, `cursor` |
| Message | `id`, `createdAt`, `dataProvider`, `data` |
| Data | `orbistatsId`, `sport`, `status`, `live`, `score`, `markets`, `version` |

Sources: [esports live scores page](https://docs.orbistats.com/sports/esports/live-scores.html) and public Orbistats repositories. The `limit` range of 1 to 1000 and `sourceName` come from a public Orbistats repository.

## Assumptions of this project
- Family classification (prematch, inplay, livescore, other) is a heuristic.
- `version` is an integer comparable within one entity and family.
- Cursor stall and loop rules.
- Shallow merge of top-level fields.

## Not used
The `/v1` Bearer style shown on some public pages.

No test here has called a live Orbistats service. Verify against your account's current documentation.
