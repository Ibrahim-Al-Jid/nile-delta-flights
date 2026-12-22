# The Spark job: design decisions

`spark/flights_stream.py`, Spark 3.2.4 on Scala 2.12, PySpark, `local[*]`. This file explains each decision in the job, so
the person answering questions about it does not have to read the code line by line.

## The JDK

Two JDKs, and `JAVA_HOME` decides which one runs which component.

- **NiFi 1.28.1 runs on JDK 21.** The project sheet requires it, with `JAVA_HOME` pointing at the JDK 21.
- **Spark 3.2.4 runs on JDK 1.8.** That is the course environment (JDK 1.8.0_202, Spark 3.2.4, Hadoop 2.7.7,
  Python 3.10.11), and Spark 3.2.x lists Java 8 and 11 as its supported runtimes.

So start NiFi from a shell with `JAVA_HOME` on the JDK 21, and run `spark-submit` from a shell with `JAVA_HOME`
on the JDK 1.8. On Windows this is the step that goes wrong quietly: a system wide `JAVA_HOME` left on JDK 21
makes Spark fail with an error that does not mention Java. If Spark has to run on a newer JDK, these options
are the usual workaround, and they are to be tested rather than assumed:

```
--conf "spark.driver.extraJavaOptions=--add-opens=java.base/sun.nio.ch=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED"
```

## The read

```python
spark.readStream.format("kafka")
     .option("kafka.bootstrap.servers", "localhost:9092")
     .option("subscribe", "flights-egypt")
     .option("startingOffsets", ...)
```

`subscribe` names one topic, which is what the course document asks for. `startingOffsets` is a command line
argument with `earliest` as the default: replaying the whole topic makes every test repeatable, because the
same saved response produces the same rows every time. `latest` is for the live demo, where the point is new
aircraft rather than the history.

## The value cast and the explicit schema

The Kafka connector hands `value` over as bytes. `selectExpr("CAST(value AS STRING) AS json")` turns it into
text, and `from_json` with a hand written schema turns that text into columns.

The schema declares **strings**, and that is not a mistake:

```python
StructField("origin_country", StringType()), StructField("altitude_m", StringType()),
StructField("velocity_ms", StringType()), StructField("on_ground", StringType()),
StructField("snapshot_time", StringType()), StructField("source", StringType())
```

NiFi's `AttributesToJSON` writes every attribute value as a JSON string, so the message really does arrive
with `"altitude_m":"11277.6"`. A schema with `DoubleType` there would give nulls with no error, and every
average would be null. The job casts on purpose afterwards, which is also where a bad value becomes a visible
null instead of a silent zero.

## The second filter

```python
filter(lower(trim(on_ground)) == "false")
filter(altitude_m is not null), filter(velocity_ms is not null), filter(country not blank)
```

The same rules as NiFi, applied again after Kafka. NiFi already filtered, so this looks redundant, and it is
on purpose: if someone edits the NiFi expression and gets it wrong, the aggregates stay correct instead of
quietly counting grounded aircraft. It is one line of cost and it makes the two stages check each other.

## The window, the watermark and the aggregation

```python
withWatermark("event_time", "10 minutes")
groupBy(window("event_time", "5 minutes"), "origin_country")
agg(count(*) as aircraft, avg(altitude_m), avg(velocity_ms))
```

- `event_time` comes from `snapshot_time`, which is the `time` field of the OpenSky response, converted with
  `to_timestamp(from_unixtime(...))`. Event time, not processing time: the window then describes when the
  aircraft were there, not when the message happened to arrive.
- The window is five minutes, the poll interval. One poll, one window, which keeps the output readable.
- The watermark is ten minutes, twice the window. A record that arrives late because one poll was delayed
  still lands in its own window; only records later than ten minutes are dropped as too late.
- `count(*)` counts aircraft because the pipeline publishes one message per aircraft per poll. `avg` of the
  two numeric columns gives the altitude and the speed of that window.

## The output mode

`append` is the default and it is what the course document describes: a window is printed only once the
watermark has passed it, so the numbers never change after they are printed. The price is a delay of about
ten to fifteen minutes between the poll and the row, which is confusing during a live demo.

`update` prints partial windows as they change, so rows appear within seconds. The job takes
`--output-mode`, and the presentation says which one is running.

## The console output

`.format("console").option("truncate", "false")` keeps every column visible. `--pretty` switches to a
`foreachBatch` printer that sorts by window start and then by count, formats the two averages to one decimal
and prints the attribution line under the table. Sorting is not possible in the console sink itself, because
a streaming sink sees one micro batch at a time, which is why the printer exists.

## The checkpoint

`.option("checkpointLocation", "./checkpoint/flights-egypt")`. It stores the offsets the query has committed
and the state of the watermark and the windows. Without it, a restart replays the topic from
`startingOffsets` again and the restart test proves nothing. With it, the second start continues after the
last committed offset.

That is also why a clean re-run of the end-to-end test starts from an empty checkpoint folder: the test wants
the whole topic replayed, the restart test wants the opposite.

## At least once, and the duplicates

The pipeline is at least once, not exactly once. A NiFi restart can republish FlowFiles that were in flight,
and a Spark restart resumes from a committed offset, so a message can be processed twice in the window that
was open. The effect is a higher count in one window, which the restart test shows and explains instead of
hiding. Exactly once would need Kafka transactions on both sides, which the course document does not ask for.
