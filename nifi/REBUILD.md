# Rebuilding the NiFi flow by hand

NiFi 1.28.1, JDK 21 with `JAVA_HOME` set. The importable template is
`nifi/template/flights-egypt-nile-delta.xml`; this file rebuilds the same flow processor by processor, so the
flow can be recreated on any machine and so every property value can be checked in review.

Two paths live in one canvas. The live path starts at `InvokeHTTP`, the fallback path starts at `GetFile`, and
they join at the `EvaluateJsonPath` that sets `snapshot_time`. Nothing after that point changes between them,
which is the property the course document asks a fallback to have. Joining before the snapshot time matters: a
replayed record must carry `snapshot_time` like a live one, or Spark has no event time to window on.

## Canvas layout

```
                                   +--------------------+
 InvokeHTTP (live source)  ------> | EvaluateJsonPath   | --> SplitJson --> EvaluateJsonPath --> UpdateAttribute
 5 min, OpenSky URL               | snapshot_time       |                                              |
                                   +--------------------+                                              v
                                                                                            RouteOnAttribute (keep)
 GetFile (fallback replay) ---------------------------------------------------------> SplitJson         |        |
                                                                                                        v        v
                                                                                             AttributesToJSON   LogAttribute
                                                                                                        |      (dropped)
                                                                                                        v
                                                                                              PublishKafka_2_6
                                                                                             flights-egypt
```

## 1. InvokeHTTP, the live source

| Property | Value |
| --- | --- |
| HTTP Method | `GET` |
| Remote URL | `https://opensky-network.org/api/states/all?lamin=29.5&lomin=30&lamax=32&lomax=33` |
| Connection Timeout | `30 secs` |
| Read Timeout | `30 secs` |
| Include Date Header | `true` |
| Follow Redirects | `true` |
| Attributes to Send | empty |
| Put Response Body In Attribute | empty |
| Always Output Response | `false` |
| send-message-body | `false` |
| Penalize on "No Retry" | `false` |
| Scheduling Strategy | Timer driven |
| Run Schedule | `300 sec` |
| Execution | All nodes |
| Comments | `Data: The OpenSky Network, https://opensky-network.org . Research and non commercial use.` |

Relationships: `Response` goes to the first `EvaluateJsonPath`; `Original`, `Failure`, `Retry` and `No Retry`
go to the `LogAttribute` named `FAILURE`.

Five minutes is not arbitrary: the anonymous allowance is 400 credits per day and this bounding box costs
1 credit per call, so 288 calls a day at five minutes stays inside it with 112 credits left for retries and
the demo.

## 2. EvaluateJsonPath, the snapshot time (before the split)

| Property | Value |
| --- | --- |
| Destination | `flowfile-attribute` |
| Return Type | `auto` |
| Path Not Found Behavior | `ignore` |
| Null Value Representation | `empty string` |
| `snapshot_time` (dynamic property) | `$.time` |

`Return Type` is `auto`, so the JSON body is kept as the FlowFile content and only attributes are added. This
processor must come **before** `SplitJson`: after the split the parent object, and with it `$.time`, is gone,
and every record would carry no event time.

Relationships: `matched` goes to `SplitJson`; `unmatched` and `failure` go to `FAILURE`.

## 3. SplitJson, one record per aircraft

| Property | Value |
| --- | --- |
| JsonPath Expression | `$.states[*]` |
| Null Value Representation | `empty string` |

When `states` is null or missing, `SplitJson` produces nothing and sends the original FlowFile to `original`.
That relationship is connected to `FAILURE` so an empty response is visible instead of looking like a broken
pipeline.

Relationships: `split` goes to the second `EvaluateJsonPath`; `original` and `failure` go to `FAILURE`.

## 4. EvaluateJsonPath, the four fields of the card

| Property | Value |
| --- | --- |
| Destination | `flowfile-attribute` |
| Return Type | `auto` |
| Path Not Found Behavior | `ignore` |
| Null Value Representation | `empty string` |
| `origin_country` | `$[2]` |
| `altitude_m` | `$[7]` |
| `on_ground` | `$[8]` |
| `velocity_ms` | `$[9]` |

After `SplitJson` each FlowFile is a JSON array, so the paths are `$[index]` and not `$.states[index]`. The
indices are the positions of the OpenSky state vector: 2 origin country, 7 barometric altitude in metres,
8 on_ground, 9 velocity in metres per second.

Relationships: `matched` goes to `UpdateAttribute`; `unmatched` and `failure` go to `FAILURE`.

## 5. UpdateAttribute, the source marker

| Property | Value |
| --- | --- |
| `source` (dynamic property) | `opensky` |

It travels into the Kafka message so every record says where it came from. Relationship `success` goes to
`RouteOnAttribute`.

## 6. RouteOnAttribute, the filter

| Property | Value |
| --- | --- |
| Routing Strategy | `Route to Property name` |
| `keep` (dynamic property) | `${on_ground:equals('false'):and(${altitude_m:isEmpty():not()}):and(${velocity_ms:isEmpty():not()}):and(${origin_country:isEmpty():not()})}` |

Read the expression in four parts:

1. `${on_ground:equals('false')}` is the card's rule. `EvaluateJsonPath` puts the value in an attribute as the
   string `false` or `true`, so the comparison is against the string, not a boolean.
2. `${altitude_m:isEmpty():not()}` drops records with no barometric altitude. A null altitude would be
   skipped by an average while the aircraft is still counted, so the count and the average would describe
   different sets of aircraft.
3. `${velocity_ms:isEmpty():not()}` drops records with no velocity, for the same reason.
4. `${origin_country:isEmpty():not()}` drops records with a blank country, because a blank group says
   nothing.

Relationships: `keep` goes to `AttributesToJSON`; `unmatched` is the drop path and goes to the `LogAttribute`
named `DROPPED`. `RouteOnAttribute` routes by property name, so there is no separate `drop` property: every
record that fails the expression leaves through `unmatched`.

To read the kept and dropped counts for the filter test, look at the queue counts on the two connections and
at the `DROPPED` log entries.

## 7. AttributesToJSON, one JSON record per message

| Property | Value |
| --- | --- |
| Attributes List | `origin_country,altitude_m,velocity_ms,on_ground,snapshot_time,source` |
| Attributes Regular Expression | empty |
| Destination | `flowfile-content` |
| Include Core Attributes | `false` |
| Null Value | `false` |
| Decimal Format | empty |

The message that leaves this processor looks like this, and the quoting matters:

```json
{"origin_country":"Turkey","altitude_m":"11277.6","velocity_ms":"248.57","on_ground":"false","snapshot_time":"1797917744","source":"opensky"}
```

Every value is a JSON string, because NiFi writes attribute values as strings. The Spark job's schema is
written against exactly this shape and casts the numbers. Do not "fix" the quoting with a script: change the
schema instead, or the two sides drift apart.

Relationships: `success` goes to `PublishKafka_2_6`; `failure` goes to `FAILURE`.

## 8. PublishKafka_2_6, the topic

| Property | Value |
| --- | --- |
| Kafka Brokers | `localhost:9092` |
| Topic Name | `flights-egypt` |
| Delivery Guarantee | `Guarantee Single Node Delivery` |
| Use Transactions | `false` |
| Kafka Key | empty |
| Max Request Size | `1 MB` |
| Acknowledgment Wait Time | `10 secs` |
| Max Metadata Wait Time | `5 secs` |
| Partition Strategy | `Default` |
| Compression Type | `none` |
| Message Header Encoding | `UTF-8` |

One FlowFile in, one Kafka message out. Relationship `success` is auto-terminated, because the proof that the
message arrived is the console consumer, not another processor. `failure` goes to `FAILURE`.

## 9. GetFile, the fallback replay

| Property | Value |
| --- | --- |
| Input Directory | the folder that holds the saved response, for example `/data/nile-delta-captures` |
| File Filter | `[^\.].*` |
| Batch Size | `10` |
| Keep Source File | `true` |
| Recurse Subdirectories | `false` |
| Ignore Hidden Files | `true` |
| Polling Interval | `6 hours` |
| Minimum File Age | `0 sec` |
| Minimum File Size | `0 B` |
| Scheduling Strategy | Timer driven |

`Keep Source File` is true so the same saved response can be replayed as often as the test needs. Point
`Input Directory` at a folder outside the repository, copy `data/fallback/opensky-states-sample.json`
into it, stop `InvokeHTTP`, start `GetFile`. Relationship `success` goes to the first `EvaluateJsonPath`,
the one that sets `snapshot_time`, so the replayed records carry their event time; `failure` goes to
`FAILURE`.

## 10 and 11. The two LogAttribute processors

`DROPPED` (log level `info`, `Log Prefix` `DROPPED`): receives the `unmatched` path of `RouteOnAttribute`, so
dropped records stay visible with their attributes. Relationship `success` auto-terminated.

`FAILURE` (log level `warn`, `Log Payload` `true`, `Log Prefix` `FAILURE`): receives every failure and
unmatched relationship of `InvokeHTTP`, both `EvaluateJsonPath` processors, `SplitJson`, `GetFile`,
`AttributesToJSON` and `PublishKafka_2_6`. Relationship `success` auto-terminated.

## Controller services

None. This project uses no processor that needs one: `DetectDuplicate` and the WebSocket processors are the
two that do, and neither appears in this flow. Take a screenshot of the empty Controller Services page anyway,
because the hand-in asks for the controller services you used and an empty page is the honest answer.

## Importing and exporting

To import the template: NiFi, then `Upload Template` in the operate palette, choose
`nifi/template/flights-egypt-nile-delta.xml`, then drag the template onto the canvas.

To export after a change: right click the canvas, `Download flow definition` for the JSON form, or
`Template` then `Export` for the XML form. The course document accepts either. Save the export under
`nifi/template/` with the date in the name.

## Starting order

1. Kafka broker up, topic created (`kafka/create-topic.sh`).
2. NiFi up, template imported, `InvokeHTTP` started, the rest of the processors started.
3. Console consumer on `flights-egypt` to see the messages.
4. The Spark job last.

Stop in the reverse order. Starting `PublishKafka_2_6` before the topic exists fills the `failure`
relationship with `UnknownTopicOrPartitionException` and is the most common first mistake.
