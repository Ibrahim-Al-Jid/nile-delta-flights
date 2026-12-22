# Delivery plan: project 18, Flights over the Nile Delta

Selected Topics, Hadoop and Apache Spark Fundamentals, Winter 2026.

This file is the whole plan. Three phases, in order. Each phase is a working unit on its own: it ends with
something you can show, and its acceptance criteria are the tests the course document asks for at that
point. Nothing in phase 2 can be checked before phase 1 publishes real records, and nothing in phase 3
exists before phase 2 prints real aggregates, so the order matters.

Who does what is up to the team. Every step below says what "done" looks like, so a member can pick a phase
up without asking anyone.

## Fixed facts used everywhere in this plan

| Item | Value |
| --- | --- |
| Source endpoint | `https://opensky-network.org/api/states/all?lamin=29.5&lomin=30&lamax=32&lomax=33` |
| Bounding box | south 29.5, west 30, north 32, east 33 (Cairo and the Nile Delta) |
| Poll interval | every 5 minutes |
| Anonymous allowance | 400 credits per day, this box costs 1 credit per call, so 288 calls a day at 5 minutes |
| Kafka topic | `flights-egypt` |
| Kafka bootstrap server | `localhost:9092`, one local broker |
| Java | JDK 21 with `JAVA_HOME` set, for NiFi |
| Apache NiFi | 1.28.1 |
| Apache Kafka | one local broker, version chosen by the team and written down (this plan assumes 3.9.0) |
| Apache Spark | `local[*]`, 3.2.4 on Scala 2.12, the Spark of the course environment |
| Spark Kafka connector | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.4` |
| Python | 3.10.11, PySpark script |
| Hadoop | 2.7.7, the Hadoop of the course environment |
| Final output | the console |

The course document leaves the Kafka version cell and the Spark version cell blank and only fixes JDK 21
and NiFi 1.28.1. The team therefore chooses Kafka and Spark and must state both in the presentation and on
the cover sheet discussion. The versions above are a working choice, not a requirement of the course.

### The OpenSky state vector, as this project uses it

The endpoint returns one JSON object with a `time` field (epoch seconds of the snapshot) and a `states`
array. Each element of `states` is an array of 17 positions. The project uses four of them:

| Index | Field | Meaning | Used for |
| --- | --- | --- | --- |
| 2 | `origin_country` | country of origin of the flight | grouping |
| 7 | `baro_altitude` | barometric altitude in metres, can be null | average altitude |
| 8 | `on_ground` | boolean, true when the aircraft is on the ground | filter |
| 9 | `velocity` | ground speed in metres per second, can be null | average velocity |

The remaining positions are not used and are not published: the aircraft address (0), the callsign (1),
the position and contact times (3, 4), the coordinates (5, 6), the track and vertical rate (10, 11), the
sensor list (12), the geometric altitude (13), the squawk code (14), the special purpose flag (15) and the
position source (16). Keeping the published record down to the four fields above is also the ethics rule of
the course document: publish and print aggregates, not identifiers.

### Two rules of our own, on top of the card's rule

The card's rule is `on_ground equals false`. The course document asks every team to add at least one rule
of its own and explain why. This plan adds two, both cheap and both about the averages being honest:

1. Drop a record whose `baro_altitude` (index 7) or `velocity` (index 9) is null. A single null would
   either make the average of that window meaningless or, worse, be silently skipped by the average while
   the aircraft is still counted, which makes the count and the average describe different sets of aircraft.
2. Drop a record whose `origin_country` (index 2) is empty. Some state vectors come back with a blank
   country, and grouping by a blank value produces a row that says nothing.

Both rules are applied in NiFi before publishing, as the course document requires, and the same ground
filter is applied again in Spark as a second guard, so a mistake in the flow cannot quietly put grounded
aircraft into the aggregates.

### What the saved sample contains

One anonymous call to the endpoint returned 3 aircraft inside the box, all three airborne, from Turkey,
Ukraine and the Russian Federation, with altitudes between 9,746 and 11,278 metres. Two things follow. First, the box is small and the counts are small, so a five minute window
will often hold a handful of aircraft and sometimes none. Second, aircraft on the ground are not
guaranteed to appear in every snapshot, which is why phase 1 builds the filter test from a saved sample
that is known to contain both cases instead of waiting for a lucky poll.

## Phase 1. Source and publish

**Goal.** NiFi polls the real OpenSky endpoint for the fixed box, turns the response into one record per
aircraft, applies the filter, and publishes one JSON record per Kafka message to `flights-egypt`. At the
end of this phase the topic carries exactly the records that survived the filter, and the team can show
how many were kept and how many were dropped.

### Steps, in order

1. **Smoke test the source before building anything.** Open the endpoint URL in a browser, or call it with
   an `InvokeHTTP` processor and look at the response. The course document gives this ten minutes. If it
   returns JSON with a `states` array, the source is alive. If it returns an error page, a rate limit
   message or an empty body, stop and capture the fallback first, because everything else in this phase
   would be built on nothing.
2. **Write the credit budget down.** 400 credits per day, 1 credit per call, 5 minutes between calls, so a
   full day of polling costs 288 credits and leaves 112 for retries, smoke tests and the demo. Do not add a
   second poller, and do not shorten the interval during the demo.
3. **Capture the fallback.** With `InvokeHTTP` connected to `PutFile` (or by saving the page from the
   browser), save one full response to a local folder outside the repository, for example
   `../nile-delta-captures/opensky-states-sample.json`. Write down the URL and the number of records in it,
   and keep those two facts with the file. This is the file the
   end-to-end test in phase 2 replays. It replaces only the live call, never the rest of the pipeline.
4. **Create the topic before starting the flow**, as the course document requires. On Linux or WSL:
   ```
   kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
     --create --topic flights-egypt --partitions 1 --replication-factor 1
   kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic flights-egypt
   ```
   On Windows use `kafka-topics.bat` with the same arguments. Record the exact command in the evidence
   folder, because the hand-in asks for the topic name and the command that created it.
5. **Build the ingestion part of the flow.** Processors, in this order, all standard NiFi 1.28.1
   processors:
   - `InvokeHTTP`: `HTTP Method` GET, `Remote URL` set to the endpoint above, `Scheduling Strategy` Timer
     driven, `Run Schedule` 300 sec. Add the OpenSky attribution in the processor comments so it travels
     with the flow.
   - `EvaluateJsonPath` (first one, before the split): `Destination` flowfile-attribute, `Return Type`
     auto so the body is kept, property `snapshot_time` = `$.time`. Setting the snapshot time before the
     split is what gives every record the same event time after the split; after the split the parent
     document is gone.
   - `SplitJson`: `JsonPath Expression` = `$.states[*]`. One FlowFile per aircraft. Route the `failure`
     and `original` relationships to a `LogAttribute` so an empty or malformed response is visible instead
     of silent.
   - `EvaluateJsonPath` (second one, after the split): `Destination` flowfile-attribute, `Return Type`
     auto, properties `origin_country` = `$[2]`, `altitude_m` = `$[7]`, `on_ground` = `$[8]`,
     `velocity_ms` = `$[9]`.
   - `RouteOnAttribute` with one rule, `keep` =
     `${on_ground:equals('false'):and(${altitude_m:isEmpty():not()}):and(${velocity_ms:isEmpty():not()}):and(${origin_country:isEmpty():not()})}`.
     The processor routes by property name, so a record that fails the rule leaves through the `unmatched`
     relationship. That path goes to `LogAttribute`, not to Kafka, which is where the dropped count is read.
   - `AttributesToJSON`: `Attributes List` = `origin_country,altitude_m,velocity_ms,on_ground,snapshot_time`,
     `Destination` flowfile-content. Add one more attribute `source` with the value `opensky` in an
     `UpdateAttribute` before this processor, so every published message says where it came from.
     Note that NiFi writes these values as JSON strings: the message is
     `{"origin_country":"Turkey","altitude_m":"11277.6","velocity_ms":"248.57","on_ground":"false","snapshot_time":"1797917744","source":"opensky"}`.
     Phase 2's schema is written against exactly this shape, so do not "fix" the quoting by hand.
   - `PublishKafka_2_6`: `Kafka Brokers` = `localhost:9092`, `Topic Name` = `flights-egypt`,
     `Delivery Guarantee` = `Guarantee Single Node Delivery`, `Use Transactions` = false,
     `Kafka Key` left empty. One FlowFile in, one Kafka message out, which is what the course document
     means by one JSON record per message.
6. **Run it and watch the queues.** Start `InvokeHTTP`. The first poll should give one FlowFile to
   `SplitJson` and then as many FlowFiles as there are aircraft. Read the queue counts and the data
   provenance: the course document's source test is exactly this, a queue count and the provenance view
   showing the JSON that arrived.
7. **Prove the topic with the console consumer**, before Spark exists:
   ```
   kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
     --topic flights-egypt --from-beginning
   ```
   Count the printed lines and compare with the `keep` count in NiFi. They must be equal.
8. **Build the fallback variant of the flow** and keep it as a second, parallel path in the same canvas:
   `GetFile` (Input Directory pointing at the capture folder, `Keep Source File` true) into the same
   `EvaluateJsonPath` that sets `snapshot_time`, and everything after it. Joining there, and not after the
   split, is what gives a replayed record its event time: without it `snapshot_time` would be empty, Spark
   would have no event time, the watermark would drop every row and the console would print nothing. Stop `InvokeHTTP` and start `GetFile` when the live source is
   unavailable. Nothing after `SplitJson` changes, which is the property the course document requires of a
   fallback.

### Acceptance criteria

- The first processor shows data, with a queue count and a provenance record that contains the real
  response (source test).
- A saved sample that contains both airborne and grounded aircraft goes through `RouteOnAttribute` with
  the expected number on each relationship (filter test). The sample can be a real capture that happens to
  contain a grounded aircraft, or a small hand built file in the same shape, and in that second case it
  must be labelled as hand built wherever it is shown.
- The console consumer prints exactly the messages NiFi published, one JSON object per line, with no
  record that should have been dropped (Kafka test).
- The kept and dropped counts for one poll are written down next to the snapshot time, for example
  "05:35 UTC, 3 states, 3 kept, 0 dropped".

### Evidence to capture in this phase

| Evidence | What it must show |
| --- | --- |
| Screenshot of the canvas, ingestion half | all processors connected, `Run Schedule` visible on `InvokeHTTP` |
| Screenshot of the `RouteOnAttribute` properties | the three rules, in the expression language |
| Screenshot of a queue with data provenance | the source test |
| Screenshot of the `RouteOnAttribute` relationships after the filter test | counts on `keep` and `drop` |
| Terminal screenshot of the console consumer | messages, and the count matching NiFi |
| Text file with the topic commands | the `--create` and `--describe` commands and their output |

### What can go wrong, and how to check it early

- **The API answers but with no aircraft.** `states` can be null or empty. Check the raw body first: if
  `states` is null, `SplitJson` produces nothing and the pipeline looks broken when it is not. Keep a
  `LogAttribute` on the `original` relationship and check it before touching the flow.
- **Rate limit or an error page instead of JSON.** The anonymous allowance is per IP address, and a shared
  campus or mobile network shares it. Check the HTTP response code on `InvokeHTTP` before blaming the flow,
  and switch to the captured fallback if the day's credits are gone.
- **The filter keeps everything.** `EvaluateJsonPath` writes `false` as the string `false`, and comparing
  it with a boolean or with `'False'` fails silently in a way that keeps the record. Print one FlowFile's
  attributes and read the exact value before writing the expression.
- **The snapshot time is missing or identical for everything.** If `EvaluateJsonPath` for `$.time` is
  placed after `SplitJson`, every record gets no time at all. Place it before the split.
- **Kafka refuses the publish.** Either the topic does not exist yet, or the broker is not on
  `localhost:9092`. `kafka-topics.sh --describe` and a console consumer answer both questions faster than
  the NiFi bulletin board does.
- **Duplicates after a NiFi restart.** A restarted flow can republish the FlowFiles that were in flight.
  This is expected and the course document asks you to explain it, not to hide it. Note the count when it
  happens so the restart test in phase 2 has something to compare against.

## Phase 2. Process in Spark

**Goal.** A PySpark Structured Streaming job reads `flights-egypt`, parses each message with an explicit
schema, applies the ground filter a second time, and prints, per five minute event time window and per
origin country, the number of aircraft with the average altitude and the average velocity. At the end of
this phase the console output is the product, and the end-to-end and restart tests are demonstrated.

### Steps, in order

1. **Point Spark at JDK 1.8, and NiFi at JDK 21.** Two JDKs on one machine, on purpose: the project sheet
   requires JDK 21 for NiFi 1.28.1 with `JAVA_HOME` set, and the course environment for Spark is JDK 1.8.0_202
   with Spark 3.2.4. Start `spark-submit` from a shell whose `JAVA_HOME` points at the JDK 1.8, and start NiFi
   from one whose `JAVA_HOME` points at the JDK 21. On Windows, set it per shell rather than system wide, or the
   second component you start will pick up the wrong one. If Spark is started on a newer JDK and fails, these
   options are the usual workaround, and they are to be tested rather than assumed:
   `--conf "spark.driver.extraJavaOptions=--add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED"`.
   Check this before writing any streaming code: a version mismatch here looks like a broken script.
2. **Warm the connector dependency once.** Run `spark-submit` with the `--packages` option while the machine
   is online, so the Kafka connector jar lands in the local Ivy cache. After that the job starts without a
   download, which matters if the classroom network blocks Maven.
3. **Write the job as one Python file**, `flights_stream.py`, with these parts in this order:
   - **The read.** `spark.readStream.format("kafka")` with
     `.option("kafka.bootstrap.servers", "localhost:9092")` and `.option("subscribe", "flights-egypt")`,
     plus `.option("startingOffsets", ...)`.
   - **The starting offset, chosen on purpose.** `earliest` for tests, because replaying the whole topic is
     what makes the end-to-end test repeatable: the same saved response gives the same counts every time.
     `latest` for the live demo, because the demo should show new aircraft, not the whole history. Make it a
     command line argument with `earliest` as the default and say out loud which one is running.
   - **The value cast.** `selectExpr("CAST(value AS STRING) AS json")`. The Kafka connector hands the value
     over as bytes; without the cast `from_json` gets binary and returns nulls with no error.
   - **The explicit schema.** A `StructType` written by hand, not inferred:
     `origin_country` string, `altitude_m` string, `velocity_ms` string, `on_ground` string,
     `snapshot_time` string, `source` string. The strings are not a mistake: NiFi's `AttributesToJSON`
     writes attribute values as JSON strings, so the schema describes the message that actually arrives.
     Then cast on purpose: `altitude_m` and `velocity_ms` to double, `snapshot_time` to long, and the event
     time to a timestamp with `to_timestamp(from_unixtime(col("snapshot_time")))`.
   - **The second ground filter and the null guard.** Keep rows where `lower(trim(on_ground)) = 'false'`,
     and drop rows whose cast altitude, cast velocity or origin country is null. This is the same rule as
     phase 1, applied again on the other side of Kafka.
   - **The windowed aggregation.** `.withWatermark("event_time", "10 minutes")`, then
     `.groupBy(window(col("event_time"), "5 minutes"), col("origin_country"))`, then
     `count(*) AS aircraft`, `avg("altitude_m") AS avg_altitude_m`, `avg("velocity_ms") AS avg_velocity_ms`.
     The watermark is twice the window, which is enough for a five minute poll interval: a late record from
     one missed poll still lands in its own window instead of being dropped.
   - **The output mode, and why.** `append` is the default, and it is what the course document describes:
     a window is printed only once the watermark has passed it, so the numbers never change after they are
     printed. The cost is a delay of about ten to fifteen minutes between the poll and the printed row, and
     during a live demo that delay is confusing, so the job also accepts `update` to print partial windows
     as they change. Say which mode is running in the presentation.
   - **The checkpoint.** `.option("checkpointLocation", "./checkpoint/flights-egypt")`. A local folder, one
     per job and per mode, and it is deleted on purpose (not by accident) before a clean re-run of the
     end-to-end test. Without it the restart test means nothing.
   - **The readable console.** `.format("console")` with `.option("truncate", "false")`, and a `select`
     that renames `window.start` and `window.end` to `window_start` and `window_end` and rounds the two
     averages to one decimal, so each row is one readable line. If the default console layout is too wide,
     print one line per row yourself inside `foreachBatch` instead, sorted by window start and then by
     count, but keep `truncate` false either way.
4. **Run it against the saved fallback first.** Stop `InvokeHTTP`, start `GetFile`, and let the topic fill
   from the captured response. Run the job with `startingOffsets earliest` and an empty checkpoint. The
   counts must equal the numbers recorded for the sample in phase 1. This is the end-to-end test and it is
   the first time the whole pipeline is checked at once.
5. **Then run it against the live source.** Restart `InvokeHTTP`, empty the checkpoint, and let it run for at
   least three polls, which is fifteen minutes. With `append`, the first row appears only after the
   watermark has passed a window, so plan the waiting time into the demo instead of assuming the job is
   broken.
6. **Do the restart test properly.** With the job printing rows, stop it with Ctrl-C, stop and restart
   NiFi, start `InvokeHTTP` again, then start the job again with the same `checkpointLocation` and the same
   `startingOffsets`. Show three things: the job resumes from the stored offsets instead of replaying the
   topic from the beginning, the previously printed windows are not printed again, and any record that was
   published twice (NiFi's own at-least-once behaviour) shows up as a higher count in its window. Explain
   the duplicate instead of removing it: the pipeline is at-least-once, and the fix would be transactions,
   which the course document does not ask for.
7. **Record the spark-submit line exactly as it ran**, including the `--packages` value:
   ```
   spark-submit --master 'local[*]' \
     --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.4 \
     flights_stream.py --bootstrap-servers localhost:9092 --topic flights-egypt \
     --starting-offsets earliest --checkpoint ./checkpoint/flights-egypt
   ```

### Acceptance criteria

- The job reads the topic, parses with the explicit schema, and prints rows; no column is null because the
  schema did not match the message.
- A five minute window appears with a watermark, and the console shows the window start, the window end, the
  origin country, the aircraft count and the two averages, with no truncated text.
- The end-to-end test on the saved fallback gives exactly the counts recorded for the sample, and the
  numbers are written down as the expected result for later runs.
- The restart test shows a resume from the checkpoint, and every duplicate is explained.
- The spark-submit command with `--packages` is written down and reproducible.

### Evidence to capture in this phase

| Evidence | What it must show |
| --- | --- |
| Screenshot of the console with the fallback run | the rows, the counts, and the command that produced them |
| Screenshot or recording of the console with the live run | at least two windows, one of them non empty |
| Screenshot of the spark-submit line | the exact `--packages` value and the arguments |
| Listing of the checkpoint folder | the `offsets` and `commits` directories |
| Screenshot of the restart test | the last rows before the stop and the first rows after the restart |
| A short note on the duplicates | how many, in which window, and why |

### What can go wrong, and how to check it early

- **Every column is null.** The schema does not match the message. Print one raw message with the console
  consumer and compare it with the schema field by field, including the fact that the numbers arrive as
  strings. Do this before touching the aggregation.
- **Nothing prints at all.** In `append` mode that is normal until the watermark closes a window. Check the
  query's progress in the Spark UI or switch to `update` once to confirm data is flowing.
- **The job starts and dies on a Java error.** See step 1. `IllegalAccessError` or `NoClassDefFoundError`
  from `sun.nio.ch` is the JDK, not the script.
- **`--packages` cannot resolve.** The machine is offline or the Ivy cache was wiped. Run it once online and
  keep the cache; alternatively download the connector jar and pass `--jars`.
- **The checkpoint path has spaces or a Windows drive letter.** Spark creates the folder but fails to
  resume. Use a short path without spaces, and one checkpoint per job.
- **The window timestamps look wrong.** They are UTC, because the event time comes from the snapshot epoch
  seconds. Convert for display or state clearly that the console is UTC.
- **A row appears with a blank country.** The country rule of phase 1 is missing or the expression is wrong.
  Check the `RouteOnAttribute` expression before changing the Spark code.

## Phase 3. Hardening and delivery

**Goal.** The pipeline is already working; this phase makes it survive the demonstration and turns it into
the hand-in the course document asks for: the back-pressure test, the full evidence set, the cover sheet,
a demo that fits the time slot, and a team where every member can explain every stage.

### Steps, in order

1. **Run the back-pressure test on purpose.** Open the connection between `RouteOnAttribute` and
   `PublishKafka_2_6` and set `Back Pressure Object Threshold` to 5 and `Back Pressure Data Size Threshold`
   to 1 MB. Stop `PublishKafka_2_6`. Start `InvokeHTTP` and let two or three polls arrive. The connection
   turns red at the threshold, the upstream processors stop being scheduled, and the source keeps polling
   into the first queue instead of losing data. Screenshot the red queue with its counts, then start
   `PublishKafka_2_6` again and screenshot the same queue draining. Put the thresholds back to their
   defaults afterwards and say in the presentation that you changed them for the test.
2. **Export the flow.** In NiFi, download the flow definition (or the template) and save it in the
   repository folder the team keeps its deliverables in, with the date in the name. The hand-in accepts
   either an exported flow definition or a template, and the export must include the processor properties,
   which both formats do.
3. **Take the canvas and controller service screenshots.** One screenshot of the whole canvas with the
   ingestion half and the fallback path both visible, one of the `RouteOnAttribute` properties, one of the
   `PublishKafka_2_6` properties, and one of the Controller Services page. This project needs no controller
   services at all: `DetectDuplicate` and the WebSocket client are the two that do, and neither is used
   here. Screenshot the empty page anyway, because the hand-in asks for the controller services you used
   and an empty page is the honest answer.
4. **Assemble the evidence set** in one folder, named by test, before the last week. The hand-in list and
   the test checklist between them ask for exactly these items:

   | Hand-in item | File in the evidence folder |
   | --- | --- |
   | NiFi flow export | `nifi-flow-definition-<date>.json` |
   | Canvas screenshots, including controller services | `nifi-canvas.png`, `nifi-controller-services.png` |
   | Kafka topic names and creation commands | `kafka-topic-commands.txt` |
   | Spark script and spark-submit command | `spark-submit-command.txt` |
   | Console output, recording or screenshots | `spark-console-live.png`, `spark-console-fallback.png` |
   | Source test | `test-1-source.png` |
   | Filter test | `test-2-filter.png` |
   | Kafka test | `test-3-kafka-consumer.png` |
   | End-to-end test | `test-4-end-to-end.png` |
   | Restart test | `test-5-restart.png` |
   | Back-pressure test | `test-6-back-pressure-before.png`, `test-6-back-pressure-after.png` |
   | Presentation | `presentation.pdf` |
   | Cover sheet | `cover-sheet.pdf` |

5. **Fill the cover sheet.** It is typed, not handwritten, except the attendance signature. Team ID, the
   members ordered by ID, full names in Arabic, the checkbox for project 18 ticked, and the marks grid
   left for the instructor.
6. **Write the demo script and rehearse it against the clock.** A demo that fits ten minutes, in this
   order, because it starts with the least fragile thing:
   - 0:00 to 1:00 the architecture on one slide: source, NiFi, one Kafka topic, Spark, console.
   - 1:00 to 3:00 the topic: `--describe`, then the console consumer showing real records.
   - 3:00 to 6:00 the NiFi canvas: a poll arriving, the split, the filter relationships with kept and
     dropped counts, then the publish.
   - 6:00 to 9:00 the Spark console. Run the fallback replay first, because it always produces the same
     rows, and keep the live run for the moment the poll is due.
   - 9:00 to 10:00 one hard question answered by one member, and the evidence folder open on screen.
   Rehearse it twice, once with the live source and once with the fallback only, because the second
   rehearsal is the one that survives a bad network.
7. **Prepare the questions.** The course gives five marks to individual questions and says every member
   must be able to explain every stage. Split the stage ownership for the demo, but prepare every member
   for all of these:
   - Why this bounding box and this poll interval, and what the credit budget allows.
   - Which fields were taken from the state vector, and what the null rules are for.
   - Why the filter runs in NiFi and again in Spark.
   - Why the message values are strings and where they are cast.
   - Why a watermark, and why ten minutes for a five minute window.
   - Why `append` and not `update`, and what the delay is.
   - What the checkpoint stores and what happens on a restart.
   - Why duplicates can appear and why they are not a bug in this design.
   - What back pressure did to the flow, and which threshold triggered it.
   - What the fallback replaces, and what it does not replace.
8. **Do a clean run from nothing** a day before the deadline: fresh terminal, broker started, topic
   created, NiFi started, flow started, job started, one window printed. A clean run catches the forgotten
   export, the stale checkpoint and the hardcoded path that only exists on one laptop.

### Acceptance criteria

- The back-pressure test is demonstrated with the queue state before and after, and the thresholds used are
  written down.
- Every row of the evidence table above exists and shows what the row says it shows.
- The cover sheet is complete and typed, with project 18 ticked.
- The demo runs end to end inside the time slot, in both rehearsals.
- Each member answers questions about all three stages, not only their own.

### What can go wrong, and how to check it early

- **The back-pressure test never triggers.** The queue drains faster than it fills, or the threshold is
  larger than the number of records one poll produces. With a box this small, set the object threshold to
  5 and stop the downstream processor, as in step 1. Check the connection configuration screenshot before
  claiming the test.
- **A screenshot is missing a detail** the marker asks for: the processor name, the property value or the
  queue count. Take screenshots while the pipeline is running, not afterwards from memory.
- **The evidence is spread over three laptops.** Keep one folder, one naming scheme, and one person who
  owns it.
- **The live source is down on the day.** The demo must still work: start with the fallback replay, and say
  plainly that the live call is replaced and the Kafka path is unchanged. The course document asks for
  exactly this fallback, so demonstrating it is not a weakness.
- **The checkpoint from a previous run hides a mistake.** Delete it deliberately before the end-to-end test
  and say so, then keep it for the restart test. Two different folders, two different purposes.
- **The demo overruns.** The Spark `append` delay is the usual cause. Rehearse with the fallback so the rows
  are already there, and keep the live run short.

## What depends on the live source, and what does not

Everything in phase 1 step 1 depends on the OpenSky endpoint answering. The smoke test is there to find out
in ten minutes rather than on the day. After the fallback has been captured, the rest of the pipeline, the
topic, the Spark job, the tests and the evidence do not depend on the source at all: the saved response
goes through the same `SplitJson`, the same filter and the same publish processors, and only the first
processor changes.

Two things stay outside the team's control and should be said out loud in the presentation: the number of
aircraft inside this box at any moment is small, so a window can be empty, and the anonymous allowance is
per IP address, so a shared network can use it up before the team does.

## The order to build it in, in one line each

1. Smoke test the source, then capture one response and write down its counts.
2. Create `flights-egypt`, build the ingestion half of the flow, prove it with the console consumer.
3. Build the fallback path next to it, and prove the filter test on a sample with both cases.
4. Write the Spark job against the fallback first, then against the live poll.
5. Do the restart test with a checkpoint that was kept on purpose.
6. Do the back-pressure test, then assemble the evidence, the cover sheet and the demo.
