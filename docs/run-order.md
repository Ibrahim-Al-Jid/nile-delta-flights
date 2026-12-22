# Run order

The order that works, from a cold machine to a printed window. Each step says what it needs and what it
proves. On Windows, `scripts\start.cmd` does steps 1 to 6 and `scripts\stop.cmd` reverses them, with the
manual parts printed at the end; the steps below are the same thing by hand.

1. **Kafka.** Start the broker, then create the topic:
   `./kafka/create-topic.sh` with `KAFKA_HOME` set. Proves nothing yet; it is the prerequisite.
2. **NiFi.** JDK 21, `JAVA_HOME` set, NiFi 1.28.1 started. Import
   `nifi/template/flights-egypt-nile-delta.xml`, or rebuild from `nifi/REBUILD.md`.
3. **Live path.** Start `InvokeHTTP` and every processor after it, leave `GetFile` stopped. First response
   within five minutes. This is test 1, the source test.
4. **Topic check.** `kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic flights-egypt
   --from-beginning`. This is test 3, the Kafka test, once the count matches what NiFi published.
5. **Filter check.** Stop `InvokeHTTP`, copy the two sample files into the `GetFile` input folder, start
   `GetFile`. Read the `keep` and `unmatched` counts. This is test 2, the filter test.
6. **Spark.** `./scripts/run-spark.sh` from the repository root. Rows appear within seconds in `update` mode,
   or after the watermark in `append` mode. This is test 4, the end to end test.
7. **Restart.** Stop the job, publish one more batch, start it again with the same `--checkpoint`. Only the
   new window is printed. This is test 5.
8. **Back pressure.** Small thresholds on one connection, stop the downstream processor, watch the queue fill
   and the upstream processor stop. This is test 6, steps in `docs/tests/06-back-pressure-test.md`.
9. **Evidence.** Collect the screenshots listed in each test document into `evidence/`, using the names in
   `docs/evidence-pack.md`, then the cover sheet, then the presentation.

Stop in the reverse order: Spark, then NiFi, then the broker.
