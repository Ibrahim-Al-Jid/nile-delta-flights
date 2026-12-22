# Phase 2 evidence

The two runs that phase 2 has to demonstrate, with the command and the console output. Spark 3.2.4 on
Scala 2.12, the Spark of the course environment, reading the Kafka topic with the matching connector.

## 1. End to end, saved messages to printed rows

Four records published to `flights-egypt`: the three airborne records of the saved response plus one record
with `on_ground` true. Command:

```
spark-submit --master 'local[*]' \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.4 \
  spark/flights_stream.py --bootstrap-servers localhost:9092 --topic flights-egypt \
  --checkpoint ./checkpoint/e2e --starting-offsets earliest --output-mode update \
  --trigger "5 seconds" --pretty --run-seconds 20
```

Output:

```
batch 0, 3 row(s)
window_start_utc      origin_country          aircraft  avg_altitude_m  avg_velocity_ms
----------------------------------------------------------------------------------------
2026-12-22 05:35:00   Russian Federation             1          9746.0            230.4
2026-12-22 05:35:00   Turkey                         1         11277.6            248.6
2026-12-22 05:35:00   Ukraine                        1         10668.0            225.8
----------------------------------------------------------------------------------------
Data: The OpenSky Network, https://opensky-network.org
```

Four messages in, three rows out, one aircraft per country, the window 2026-12-22 05:35:00 to 05:40:00 UTC,
and the grounded record did not appear.

## 2. Restart test, same checkpointLocation

Run 1 with a fresh checkpoint and three records in the topic, then two more records with a later
`snapshot_time`, then run 2 with the same checkpoint.

```
=== run 1, fresh checkpoint
batch 0, 3 row(s)
window_start_utc      origin_country          aircraft  avg_altitude_m  avg_velocity_ms
----------------------------------------------------------------------------------------
2026-12-22 05:35:00   Russian Federation             1          9746.0            230.4
2026-12-22 05:35:00   Turkey                         1         11277.6            248.6
2026-12-22 05:35:00   Ukraine                        1         10668.0            225.8
----------------------------------------------------------------------------------------
Data: The OpenSky Network, https://opensky-network.org

=== run 2, same checkpointLocation
batch 2, 2 row(s)
window_start_utc      origin_country          aircraft  avg_altitude_m  avg_velocity_ms
----------------------------------------------------------------------------------------
2026-12-22 05:40:00   Egypt                          1          3048.0            132.5
2026-12-22 05:40:00   Turkey                         1         10972.8            241.2
----------------------------------------------------------------------------------------
Data: The OpenSky Network, https://opensky-network.org
```

Run 2 printed only the new window. The job resumed from the committed offsets, it did not replay the topic
from the beginning, and the closed window was not printed again. That is the restart test.

## 3. What the team captures

- The console screenshot or recording of the job running in front of the NiFi flow, listed in
  `docs/tests/04-end-to-end-test.md`.
- The duplicate case, which needs a NiFi restart with FlowFiles in flight. `docs/tests/05-restart-test.md`
  says what to look for and how to explain it.
