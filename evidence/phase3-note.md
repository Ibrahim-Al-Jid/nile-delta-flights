# Delivery note

What the repository already holds, and what the team still has to capture or fill in before the hand-in.

## In the repository

| Item | Where |
| --- | --- |
| The NiFi template and the rebuild document | `nifi/` |
| The saved OpenSky response and its provenance | `data/fallback/` |
| The filter rules and 14 passing tests | `tests/` |
| The Kafka topic, producer and consumer output | `evidence/phase1-evidence.md` |
| The Spark job, its end to end run and its restart run | `spark/`, `evidence/phase2-evidence.md` |
| The six test documents | `docs/tests/` |
| The presentation | `docs/presentation/` |
| The evidence pack index and the run order | `docs/evidence-pack.md`, `docs/run-order.md` |
| The cover sheet guide | `docs/cover-sheet.md` |

## To capture or fill in

| Item | Where the steps are |
| --- | --- |
| Canvas screenshot, live path | `docs/tests/01-source-test.md` |
| Canvas screenshot, filter relationships | `docs/tests/02-filter-test.md` |
| Controller services screenshot. This flow uses none, so it shows an empty page | `nifi/REBUILD.md`, last section |
| Console consumer screenshot with NiFi publishing | `docs/tests/03-kafka-test.md` |
| Console screenshot or recording of the Spark job in front of the flow | `docs/tests/04-end-to-end-test.md` |
| Back pressure screenshots | `docs/tests/06-back-pressure-test.md` |
| The duplicate case during a NiFi restart | `docs/tests/05-restart-test.md` |
| Cover sheet with names, IDs and Team ID | `docs/cover-sheet.md` |
