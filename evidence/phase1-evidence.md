# Phase 1 evidence, 2026-12-22

What was actually run, on which machine, with which versions, and what is left for the team's own machine.
Every output block below is copied from a real run.

## The machine

| Item | Value |
| --- | --- |
| CPU and RAM | 1 vCPU, 2 GB, no Docker |
| Java | OpenJDK 11.0.30 |
| Kafka | 3.9.0, Scala 2.13 build, KRaft, `--standalone`, one broker, heap 256 MB |
| Spark | 3.5.1, PySpark from pip, `local[1]`, driver 512 MB |
| Python | 3.10.12 |
| NiFi | not available here: NiFi 1.28.1 wants JDK 21 and about 2 GB, this machine has JDK 11 and 1 GB free |

## 1. Source test, the real call

```
GET https://opensky-network.org/api/states/all?lamin=29.5&lomin=30&lamax=32&lomax=33
requested at 2026-12-22T05:48:07Z, answered at 2026-12-22T05:48:08Z
```

Result: a JSON object with `time` 1797917744 (2026-12-22T05:35:44Z) and 3 states, all three airborne, from
Turkey, Ukraine and the Russian Federation. The body is saved, unmodified apart from pretty printing, as
`data/fallback/opensky-states-20261222T054807Z.json`.

The queue count and the data provenance view that the course asks for are NiFi screenshots and are produced
on the team's machine, see `docs/tests/01-source-test.md`.

## 2. Filter test, the same rules in Python

Command: `cd tests && python3 -m unittest discover -s . -v`

```
test_all_on_the_ground (test_filter_rules.EdgeCaseTest) ... ok
test_blank_country_is_dropped (test_filter_rules.EdgeCaseTest) ... ok
test_empty_states_is_not_an_error (test_filter_rules.EdgeCaseTest) ... ok
test_null_velocity_is_dropped (test_filter_rules.EdgeCaseTest) ... ok
test_string_boolean_from_the_nifi_attribute (test_filter_rules.EdgeCaseTest) ... ok
test_aggregates_ignore_dropped_records (test_filter_rules.MixedFixtureTest) ... ok
test_counts (test_filter_rules.MixedFixtureTest) ... ok
test_fixture_is_labelled_as_hand_built (test_filter_rules.MixedFixtureTest) ... ok
test_kept_records_are_the_airborne_ones (test_filter_rules.MixedFixtureTest) ... ok
test_aggregates (test_filter_rules.RealSnapshotTest) ... ok
test_counts (test_filter_rules.RealSnapshotTest) ... ok
test_no_aircraft_on_the_ground (test_filter_rules.RealSnapshotTest)
The case the filter test has to cover explicitly: nothing to drop, and nothing dropped wrongly. ... ok
test_snapshot_is_well_formed (test_filter_rules.RealSnapshotTest) ... ok
test_window_bounds (test_filter_rules.RealSnapshotTest) ... ok

----------------------------------------------------------------------
Ran 14 tests in 0.005s

OK
```

The saved live response gives 3 records kept and 0 dropped, because nothing in the box was on the ground at
that moment. The hand built fixture `data/test-fixtures/mixed-snapshot.json` gives 2 kept and 2 dropped, one
for `on_ground` true and one for a null altitude.

## 3. Kafka test

Commands, in order:

```
bin/kafka-storage.sh random-uuid
bin/kafka-storage.sh format -t <cluster-id> -c config/kraft/server.properties --standalone
bin/kafka-server-start.sh config/kraft/server.properties
bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic flights-egypt --partitions 1 --replication-factor 1
bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic flights-egypt
bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic flights-egypt < records.txt
bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic flights-egypt --from-beginning --timeout-ms 8000
```

`--create`:

```
Created topic flights-egypt.
```

`--describe`:

```
Topic: flights-egypt	TopicId: ybz1nffbQ7u5AXyePBvCNg	PartitionCount: 1	ReplicationFactor: 1	Configs: segment.bytes=1073741824
	Topic: flights-egypt	Partition: 0	Leader: 1	Replicas: 1	Isr: 1	Elr: 	LastKnownElr:
```

Console consumer, from the beginning:

```
{"origin_country":"Turkey","altitude_m":"11277.6","velocity_ms":"248.57","on_ground":"false","snapshot_time":"1797917744","source":"opensky"}
{"origin_country":"Ukraine","altitude_m":"10668","velocity_ms":"225.75","on_ground":"false","snapshot_time":"1797917744","source":"opensky"}
{"origin_country":"Russian Federation","altitude_m":"9745.98","velocity_ms":"230.41","on_ground":"false","snapshot_time":"1797917744","source":"opensky"}
```

Three lines, one JSON object each, exactly the three records that were produced. The broker was up two
seconds after start.

## 4. What this does not cover

- NiFi did not run here, so no canvas screenshot, queue count or controller services screenshot is claimed.
  The three test documents list the exact screenshots to take and what each one must show.
- The Kafka test proves the topic, the message shape and the consumer. It does not prove that
  `PublishKafka_2_6` published those messages; that is the NiFi screenshot on the team's machine.
- The Spark run that consumes this topic belongs to phase 2 and is recorded there.

## What the team runs on Windows

1. Install JDK 21 and set `JAVA_HOME`, NiFi 1.28.1, Kafka (WSL2 is easiest, per the course document),
   Spark 3.5.1 and Python 3.
2. Start the broker and run `kafka/create-topic.sh`, or the `kafka-topics.bat` equivalents.
3. Import `nifi/template/flights-egypt-nile-delta.xml`, start `InvokeHTTP` and the rest, take the three
   screenshots in `docs/tests/01-source-test.md`.
4. Copy the two sample files into the `GetFile` input folder, stop `InvokeHTTP`, start `GetFile`, take the
   screenshots in `docs/tests/02-filter-test.md`.
5. Run the console consumer and take the screenshots in `docs/tests/03-kafka-test.md`.
