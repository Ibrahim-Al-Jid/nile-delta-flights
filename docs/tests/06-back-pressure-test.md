# Test 6, back-pressure test

Course checklist item: "Back-pressure test: set a small queue threshold, stop the downstream processor, start
the source, and show what NiFi does."

What it proves: when the consumer of a queue is stopped, NiFi stops pulling instead of losing data, and it
starts again by itself when the queue drains.

## Steps on the team's machine

1. Stop the flow and wait for the queues to empty.
2. Open the connection between `RouteOnAttribute` (`keep`) and `AttributesToJSON`. In `Settings`, set:
   - `Back Pressure Object Threshold` = `5`
   - `Back Pressure Data Size Threshold` = `1 MB`
3. Stop `AttributesToJSON` and `PublishKafka_2_6`, leave everything upstream running.
4. Start `InvokeHTTP`, and wait for two polls, so about ten minutes, or replay the saved response with
   `GetFile` twice to get there in seconds. The second way is faster for the demonstration and is the one to
   use in the rehearsal.
5. Watch the connection between `RouteOnAttribute` and `AttributesToJSON`. At 5 queued FlowFiles it turns red
   and shows `5 (5 queued)`. The upstream processors stop being scheduled: their status says
   `Stopped by back pressure`, and `InvokeHTTP` stops polling.
6. Screenshot the red connection with its count, and the upstream processor status.
7. Start `AttributesToJSON` and `PublishKafka_2_6` again. The queue drains, the connection turns green, the
   upstream processors resume on their own.
8. Screenshot the drained queue.
9. Put both thresholds back to their defaults (`10000` objects, `1 GB`) before the demo, and say in the
   presentation that they were changed for the test.

## What good looks like

- The queue stops at exactly the object threshold, not above it.
- The source processor shows back pressure rather than an error, and the FlowFiles already in the queue are
  all still there.
- Nothing is lost: after restarting the downstream processors, the number of messages in `flights-egypt`
  equals the number that was queued plus the ones published before the test.
- Resuming needs no manual action beyond starting the downstream processor.

## What to say about it

Back pressure is NiFi's flow control, not a failure. It exists so a slow consumer (Kafka, in this project)
cannot be flooded by a fast producer, which here is one HTTP call every five minutes. It is also the reason
the source keeps polling into the first queue while the rest of the flow is blocked, which is the behaviour
the test is meant to show.

## Evidence to capture

| File | What it must show |
| --- | --- |
| `evidence/back-pressure-thresholds.png` | the connection settings with 5 and 1 MB visible |
| `evidence/back-pressure-queue.png` | the red connection, the count, and the processor marked back pressure |
| `evidence/back-pressure-drained.png` | the same connection after the downstream restart, empty and green |
