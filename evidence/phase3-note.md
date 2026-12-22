# Phase 3 note

Phase 3 is delivery work, and most of it is a file that has to be produced on a machine with a running NiFi.
This file says plainly what is not here, so nothing in the repository pretends otherwise.

## Not produced here

| Item | Why | Where the steps are |
| --- | --- | --- |
| Canvas screenshot, live path | needs a running NiFi, and NiFi 1.28.1 needs JDK 21 and about 2 GB, which this machine does not have | `docs/tests/01-source-test.md` |
| Canvas screenshot, filter relationships | same | `docs/tests/02-filter-test.md` |
| Controller services screenshot | same. This flow uses no controller services, so the screenshot shows an empty page | `nifi/REBUILD.md`, last section |
| Console consumer screenshot with NiFi publishing | same | `docs/tests/03-kafka-test.md` |
| Console screenshot or recording of the Spark job in front of NiFi | same, the job itself did run here against a topic filled by the console producer | `docs/tests/04-end-to-end-test.md` |
| Back pressure screenshots | same | `docs/tests/06-back-pressure-test.md` |
| Duplicate case during a NiFi restart | same | `docs/tests/05-restart-test.md` |
| Cover sheet with names, IDs and Team ID | the team's own information | `docs/cover-sheet.md` |

## Produced here

| Item | Where |
| --- | --- |
| The NiFi template and the rebuild document | `nifi/` |
| The saved OpenSky response and its provenance | `data/fallback/` |
| The filter rules and 14 passing tests | `tests/` |
| The Kafka topic, producer and consumer run | `evidence/phase1-evidence.md` |
| The Spark job, its end to end run and its restart run | `spark/`, `evidence/phase2-evidence.md` |
| The presentation | `docs/presentation/` |
| The evidence pack index and the run order | `docs/evidence-pack.md`, `docs/run-order.md` |
