# Test 5, restart test

Course checklist item: "Restart test: stop and restart NiFi and the Spark query (same checkpointLocation);
show how the pipeline resumes and explain any duplicates you see."

What it proves: the job resumes from the committed offsets instead of replaying the topic, and the team can
explain the duplicates that at-least-once delivery produces.

## Steps

1. Topic created and holding a first batch of messages, one snapshot, so one window.
2. Delete the checkpoint folder, start the job with `--starting-offsets earliest`, and let it print the
   window. Stop it with Ctrl-C.
3. Publish a second batch of messages with a later `snapshot_time`, so they fall in the next window.
4. Start the job again with the same `--checkpoint` value and the same `--starting-offsets earliest`.
5. Watch what it prints. It must print only the second window. The first window is not printed again, because
   its offsets are committed and its windows are closed in the checkpoint state.
6. Stop and restart NiFi as well, start `InvokeHTTP` again, and watch the count of the open window. A
   republished FlowFile shows up as a higher count in that window. Say so out loud and explain why: the
   pipeline is at least once.

## What the output looks like when it works

```
=== run 1, fresh checkpoint
batch 0, 3 row(s)
2026-12-22 05:35:00   Russian Federation             1          9746.0            230.4
2026-12-22 05:35:00   Turkey                         1         11277.6            248.6
2026-12-22 05:35:00   Ukraine                        1         10668.0            225.8

=== run 2, same checkpointLocation
batch 2, 2 row(s)
2026-12-22 05:40:00   Egypt                          1          3048.0            132.5
2026-12-22 05:40:00   Turkey                         1         10972.8            241.2
```

Run 2 printed only the new window. That is the resume, and it is the whole point of the checkpoint.

## Explaining the duplicates

A duplicate appears when a message is processed twice. Two things cause it here:

- NiFi's `PublishKafka_2_6` guarantees delivery to the broker, not exactly one publish. A restart with
  FlowFiles in flight can publish one twice.
- Spark commits offsets after a micro batch completes. If the job dies between writing output and committing,
  the batch is replayed on restart.

The visible effect is a higher `aircraft` count in the window that was open. It is not a bug in the design,
and exactly once would need transactions on both sides, which the course document does not require.

## What was run on the build machine

The two runs above are real, from this machine, on Kafka 3.9.0 and Spark 3.5.1, in one sequence with the same
checkpoint folder. Full output in `evidence/phase2-evidence.md`.

## Evidence to capture

| File | What it must show |
| --- | --- |
| `evidence/restart-run1.png` | the first run and its window |
| `evidence/restart-run2.png` | the second run, same checkpoint, only the new window |
| `evidence/restart-checkpoint.png` | the checkpoint folder with `offsets` and `commits` |
