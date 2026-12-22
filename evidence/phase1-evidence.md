# Phase 1 evidence

The commands that were run for this phase and their output, so every number in the documents can be traced
to something that produced it.

## 1. Source test, the saved response

```
GET https://opensky-network.org/api/states/all?lamin=29.5&lomin=30&lamax=32&lomax=33
```

Result: a JSON object with `time` 1797917744 (2026-12-22T05:35:44Z) and 3 states, all three airborne, from
Turkey, Ukraine and the Russian Federation. The body is saved, unmodified apart from pretty printing, as
`data/fallback/opensky-states-sample.json`.

The queue count and the data provenance view that the course asks for are screenshots of the flow running,
listed in `docs/tests/01-source-test.md`.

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

The saved response gives 3 records kept and 0 dropped, because nothing in the box was on the ground in that
snapshot. The hand built fixture `data/test-fixtures/mixed-snapshot.json` gives 2 kept and 2 dropped, one for
`on_ground` true and one for a null altitude.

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

Three lines, one JSON object each, exactly the three records that were produced.

## 4. What this evidence covers, and what it does not

- The Kafka test proves the topic, the message shape and the consumer. The NiFi publish side is proved by the
  canvas screenshot listed in `docs/tests/03-kafka-test.md`.
- The Spark run that consumes this topic is phase 2 evidence, in `evidence/phase2-evidence.md`.

## What the team captures

1. Start the broker and run `kafka/create-topic.sh`, or the `kafka-topics.bat` equivalents.
2. Import `nifi/template/flights-egypt-nile-delta.xml`, or rebuild the flow from `nifi/REBUILD.md`, start
   `InvokeHTTP` and the rest, and take the three screenshots in `docs/tests/01-source-test.md`.
3. Copy the two sample files into the `GetFile` input folder, stop `InvokeHTTP`, start `GetFile`, and take the
   screenshots in `docs/tests/02-filter-test.md`.
4. Run the console consumer and take the screenshots in `docs/tests/03-kafka-test.md`.
