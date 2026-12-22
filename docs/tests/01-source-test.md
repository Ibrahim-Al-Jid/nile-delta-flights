# Test 1, source test

Course checklist item: "Source test: the first processor shows data (queue counts and data provenance)."

What it proves: the flow reaches the real source and the first processor receives a real response, not an
error page and not an empty body.

## Steps

1. Start the Kafka broker and create the topic, so the end of the flow has somewhere to publish:
   `./kafka/create-topic.sh`.
2. Start NiFi and import `nifi/template/flights-egypt-nile-delta.xml`.
3. Start every processor except `GetFile`. Leave `GetFile` stopped, because it is the fallback path.
4. Open the queue between `InvokeHTTP` and `EvaluateJsonPath` (the `Response` relationship). The queue count
   must go from 0 to 1 within five minutes.
5. Right click one FlowFile in that queue, `View data provenance`, and open the `DETAILS` tab.

## What good looks like

- Queue count 1 on the `Response` connection, and the FlowFile moves on within a second.
- The provenance record shows `REQUEST_URL` equal to the OpenSky URL, `STATUS_CODE` 200, and a payload that
  starts with `{"time":` and contains `"states":[`.
- The queue after `SplitJson` holds as many FlowFiles as there were aircraft, and the `original` relationship
  of `SplitJson` is empty. A FlowFile on `original` means `states` was null or missing, which is a source
  problem, not a flow problem.
- The `FAILURE` LogAttribute has no entries.

## The numbers from the capture on 2026-12-22

One anonymous call at 05:48:07Z returned `time` 1797917744 (05:35:44Z) and 3 states, all three airborne, from
Turkey, Ukraine and the Russian Federation. So the expected queue counts for a replay of that file are: 1 on
`Response`, 3 after `SplitJson`, 3 kept, 0 dropped. See `evidence/2026-12-22-source-test/`.

## Evidence to capture

| File | What it must show |
| --- | --- |
| `evidence/source-test-queue.png` | the `Response` queue with its count, and the canvas behind it |
| `evidence/source-test-provenance.png` | the provenance details: URL, status 200, payload with `states` |
| `evidence/source-test-split-queue.png` | the queue after `SplitJson` with the record count |

## If the source is not answering

Do not debug the flow first. Open the URL in a browser. If the browser shows an error page, a rate limit
message, or JSON with `"states":null`, the source is the problem: stop `InvokeHTTP`, start `GetFile` with the
saved response in its input folder, and carry on with the fallback path. Record the time and the HTTP code in
the evidence, because "the source was down and we used the fallback" is a legitimate result the course
document explicitly allows.
