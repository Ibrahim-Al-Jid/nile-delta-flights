# Phase 2 evidence, 2026-12-22

Everything here was produced on the build machine: 1 vCPU, 2 GB, OpenJDK 11.0.30, Kafka 3.9.0 in KRaft mode
with a 256 MB heap, PySpark 3.5.1 with a 512 MB driver, `local[1]`. Nothing is illustrative.

## 1. End to end, saved messages to printed rows

Four records published to `flights-egypt`: the three airborne records of the saved response plus one record
with `on_ground` true. Command:

```
spark-submit --master 'local[1]' --driver-memory 512m \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  spark/flights_stream.py --bootstrap-servers localhost:9092 --topic flights-egypt \
  --checkpoint /tmp/ckpt-e2e2 --starting-offsets earliest --output-mode update \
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
and the grounded record did not appear. Exit code 0.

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

## 3. What this does not cover

- The console screenshots and the recording that the hand-in asks for are taken on the team's machine with
  the NiFi flow in front of the job. Here the messages were produced with the console producer, because NiFi
  cannot run on this machine.
- The duplicate case needs a NiFi restart with FlowFiles in flight, so the observed duplicates are left to
  the team's run. `docs/tests/05-restart-test.md` says exactly what to look for and how to explain it.
