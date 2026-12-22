# Test 3, Kafka test

Course checklist item: "Kafka test: the console consumer on the topic shows exactly the messages NiFi
published."

What it proves: one JSON record per Kafka message, and nothing in the topic that the filter should have
dropped.

## Commands

Create the topic before starting the flow. The script wraps these three commands:

```bash
kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic flights-egypt --partitions 1 --replication-factor 1

kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic flights-egypt

kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic flights-egypt --from-beginning
```

On Windows use `kafka-topics.bat` and `kafka-console-consumer.bat`, or run the same commands inside WSL2.

`--from-beginning` is what makes the count comparable: it replays everything the topic holds, so the number of
lines equals the number of messages published since the topic was created. If the topic already holds messages
from an earlier run, delete it and create it again before the test, or the count will not match and the
mismatch will look like a bug.

## Steps

1. Create the topic with `./kafka/create-topic.sh`.
2. Start the consumer in its own terminal, with `--from-beginning`.
3. Start the flow (`InvokeHTTP`, or `GetFile` with the saved response).
4. Compare the number of consumer lines with the number of FlowFiles that reached `PublishKafka_2_6`.
5. Check one line by eye: it must be a single JSON object with the six fields, no array, no wrapper, and no
   pretty printing. A message that spans several lines means `SplitJson` or `AttributesToJSON` is missing.

## Expected result for the saved response

Three lines, one per airborne record, in this shape:

```json
{"origin_country":"Turkey","altitude_m":"11277.6","velocity_ms":"248.57","on_ground":"false","snapshot_time":"1797917744","source":"opensky"}
{"origin_country":"Ukraine","altitude_m":"10668","velocity_ms":"225.75","on_ground":"false","snapshot_time":"1797917744","source":"opensky"}
{"origin_country":"Russian Federation","altitude_m":"9745.98","velocity_ms":"230.41","on_ground":"false","snapshot_time":"1797917744","source":"opensky"}
```

For the mixed fixture the expected result is two lines, and the grounded record and the null altitude record
must not appear.

## What was run on the build machine

Kafka 3.9.0 in KRaft mode, one broker, one partition, heap 256 MB, on OpenJDK 11: the topic was created,
three records in the message shape above were published with the console producer, and the console consumer
read back exactly three lines. Output in `evidence/2026-12-22-kafka-test/`. That folder also says what it does
not prove, which is the NiFi publish side.

## Evidence to capture

| File | What it must show |
| --- | --- |
| `evidence/kafka-topic-create.png` | the `--create` command and its output |
| `evidence/kafka-topic-describe.png` | the `--describe` output, partition 0, leader present |
| `evidence/kafka-consumer.png` | the consumer lines, and the count matching the FlowFiles published |
| `evidence/kafka-publish-properties.png` | the `PublishKafka_2_6` properties, broker and topic visible |
