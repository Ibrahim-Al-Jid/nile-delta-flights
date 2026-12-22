# The hand-in pack

What the course asks to be handed in, and where each item is in this repository or on the team's machine.
"Present" means the file exists in the repository. "To produce" means it needs the NiFi canvas, or the
team's own names, and the team captures it.

| Hand-in item (course wording) | Where it is | Status |
| --- | --- | --- |
| The NiFi flow, exported flow definition or template | `nifi/template/flights-egypt-nile-delta.xml`, and `nifi/REBUILD.md` to rebuild it by hand | Present. The export is the template itself; after any change, export again from the canvas into `nifi/template/` with the date in the name |
| Screenshots of the running canvas | `evidence/canvas.png`, `evidence/canvas-filter.png` | To produce, steps in `docs/tests/01-source-test.md` and `02-filter-test.md` |
| Screenshots of the controller services used | `evidence/controller-services.png` | To produce. This flow uses none, so the screenshot shows an empty page, which is the honest answer |
| Kafka topic names and the commands used to create them | `kafka/create-topic.sh`, and the outputs in `evidence/phase1-evidence.md` | Present |
| The Spark script | `spark/flights_stream.py` | Present |
| The spark-submit command with `--packages` | `scripts/run-spark.sh`, `docs/spark-job.md`, `evidence/phase2-evidence.md` | Present |
| A recording or screenshots of the console output | `evidence/phase2-evidence.md` has the text; `evidence/console.png` or `evidence/console.mp4` | Text present. The picture or recording is to produce, on the team's machine |
| Test evidence, one item for each of the six tests | `evidence/` and the six files in `docs/tests/` | Source, filter, Kafka, end to end and restart are recorded in `evidence/`; back pressure is to produce |
| The presentation | `docs/presentation/nile-delta-flights.pptx` and `.pdf` | Present |
| The completed cover sheet, team members and Team ID | `docs/cover-sheet.md` | To produce: the team fills the names, the IDs and the Team ID |

## The six tests and their evidence

| Test | Document | In the repository | To capture |
| --- | --- | --- | --- |
| 1 Source | `docs/tests/01-source-test.md` | the saved response body; the queue count and provenance view are the NiFi screenshot, to capture | `evidence/source-test-queue.png`, `evidence/source-test-provenance.png` |
| 2 Filter | `docs/tests/02-filter-test.md` | 14 passing tests | `evidence/filter-test-real.png`, `evidence/filter-test-mixed.png` |
| 3 Kafka | `docs/tests/03-kafka-test.md` | the topic, producer and consumer output; the proof that NiFi published is the canvas screenshot, to capture | `evidence/kafka-consumer.png` |
| 4 End to end | `docs/tests/04-end-to-end-test.md` | the printed rows in `evidence/phase2-evidence.md` | `evidence/end-to-end-console.png` |
| 5 Restart | `docs/tests/05-restart-test.md` | run 1 and run 2, same checkpoint | `evidence/restart-run2.png` |
| 6 Back pressure | `docs/tests/06-back-pressure-test.md` | none yet | `evidence/back-pressure-queue.png` and the two others listed there |

## File naming rule

One folder, `evidence/`, flat, the names above, nothing else. A screenshot without the processor name, the
property value or the count visible is not evidence of anything, so check each one against the "what it must
show" column in its test document before the hand-in.
