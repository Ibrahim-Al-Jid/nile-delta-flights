# Test 4, end-to-end test

Course checklist item: "End-to-end test: feed a saved fallback response with a known number of records and
check that the expected counts come out."

What it proves: the whole path, from a saved response through the flow, Kafka and Spark, produces the
expected numbers, not just plausible ones.

## The input and the expected result

`data/fallback/opensky-states-20261222T054807Z.json`: 3 records, all airborne, one from each of Turkey,
Ukraine and the Russian Federation, all in the snapshot at 1797917744, which is 2026-12-22T05:35:44Z.

| Expected | Value |
| --- | --- |
| Messages published to `flights-egypt` | 3 |
| Records kept by the filter | 3 |
| Records dropped | 0 |
| Rows printed by Spark | 3, one per country |
| Window | 2026-12-22 05:35:00 to 05:40:00 UTC |
| Turkey | 1 aircraft, 11277.6 m, 248.6 m/s |
| Ukraine | 1 aircraft, 10668.0 m, 225.8 m/s |
| Russian Federation | 1 aircraft, 9746.0 m, 230.4 m/s |

The averages are the same as the single values because each country has one aircraft. Use the mixed fixture
as well to see an average over more than one record for the same country.

## Steps

1. Create the topic with `./kafka/create-topic.sh`, and delete it first if it holds messages from an earlier
   run, so the message count is unambiguous.
2. Delete the checkpoint folder, so the job replays the whole topic.
3. Put the saved response in the `GetFile` input folder, stop `InvokeHTTP`, start `GetFile`.
4. Start the console consumer and count the lines.
5. Run the job:
   `spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 spark/flights_stream.py --starting-offsets earliest --output-mode update --pretty`
6. Compare every number with the table above.

## What was run on the build machine

Kafka 3.9.0 and Spark 3.5.1 on OpenJDK 11, four messages produced (the three above plus one grounded record),
the job printed batch 0 with three rows and the window 2026-12-22 05:35:00, and the grounded record did not
appear. Output in `evidence/phase2-evidence.md`.

## Evidence to capture

| File | What it must show |
| --- | --- |
| `evidence/end-to-end-consumer.png` | the console consumer with the messages of the saved response |
| `evidence/end-to-end-console.png` | the Spark console with the three rows and the window |
| `evidence/end-to-end-command.png` | the spark-submit line with `--packages` visible |
