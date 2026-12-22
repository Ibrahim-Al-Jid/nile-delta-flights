# Flights over the Nile Delta

Selected Topics, Hadoop and Apache Spark Fundamentals, Winter 2026
Project 18 of 25: Flights over the Nile Delta

The project watches the aircraft flying over Cairo and the Nile Delta. NiFi polls the OpenSky Network
states endpoint for one fixed bounding box every five minutes, splits the response into one record per
aircraft, keeps only the airborne ones, and publishes one JSON record per Kafka message to `flights-egypt`.
Spark Structured Streaming reads that topic, parses each message with an explicit schema, and prints, per
five minute window and per origin country, the number of aircraft with the average altitude and the average
velocity.

The delivery plan is in [PLAN.md](PLAN.md).

## Repository layout

```
README.md                      this file
PLAN.md                        the three phase delivery plan
nifi/template/                 the importable NiFi 1.28.1 template
nifi/REBUILD.md                the same flow, processor by processor, with every property value
kafka/create-topic.sh          creates the topic flights-egypt and describes it
scripts/capture-fallback.sh    saves one real OpenSky response for offline use
data/fallback/                 the saved real response, with its source URL and record counts
data/test-fixtures/            hand built records for the filter test, labelled as hand built
tests/filter_rules.py          the filter rules in Python, the same rules as the NiFi expression
tests/test_filter_rules.py     14 tests over the saved response, the fixture and the edge cases
docs/tests/                    the six tests, step by step, with the screenshots each one needs
docs/run-order.md              the order to run everything in
docs/evidence-pack.md          the hand-in list mapped to files, present or to produce
docs/cover-sheet.md            what goes on the course cover sheet
docs/presentation/             the deck, .pptx and .pdf
docs/spark-job.md              why the Spark job is built the way it is
scripts/run-spark.sh           the spark-submit line with --packages and safe defaults
spark/flights_stream.py        the PySpark Structured Streaming job
evidence/                      the recorded outputs of the tests
```

## Run order

1. **Kafka up, then the topic.** Start the broker, then:
   ```
   ./kafka/create-topic.sh
   ```
   Set `KAFKA_HOME` if Kafka is not at `~/kafka`. On Windows run the same two `kafka-topics` commands with
   `.bat` scripts, or use WSL2.
2. **NiFi up, template imported.** JDK 21 with `JAVA_HOME` set, NiFi 1.28.1, then
   `Upload Template` with `nifi/template/flights-egypt-nile-delta.xml`. If the import is refused, rebuild the
   flow from `nifi/REBUILD.md`, which has every processor and property value.
3. **Start the live path.** Start `InvokeHTTP` and the rest of the processors, leave `GetFile` stopped. The
   first response arrives within five minutes.
4. **Check the topic.** In a second terminal:
   ```
   kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
     --topic flights-egypt --from-beginning
   ```
5. **Run the Spark job.** From the repository root:
   ```
   ./scripts/run-spark.sh
   ```
   which is the same as:
   ```
   spark-submit --master 'local[*]' \
     --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.4 \
     spark/flights_stream.py --starting-offsets earliest --output-mode update --pretty
   ```
   `earliest` replays the topic so the test is repeatable, `latest` reads only new data for the live demo.
   `append` prints a window only after the ten minute watermark has passed it, which is the behaviour the
   course document describes; `update` prints partial windows as they change and is easier to show. Spark runs on
   JDK 1.8 here, so `JAVA_HOME` must point at it when this command runs, not at NiFi's JDK 21.
6. **Offline demo.** Stop `InvokeHTTP`, start `GetFile` with the saved response in its input folder. It joins
   the flow before the snapshot time is read, so nothing after that point changes.
7. **Tests.** `docs/tests/01-source-test.md` to `05-restart-test.md`, and
   `cd tests && python3 -m unittest discover -s . -v` for the filter rules.

## Starting everything on Windows

`scripts\start.cmd` starts the three components in the right order and with the right JDK each time. It is not
required, the run order below is the same by hand, but it removes the two mistakes that cost the most time: a
`JAVA_HOME` left on the wrong JDK, and a topic that does not exist yet.

What it does, in order:

1. Checks what it needs and prints what is missing instead of failing later: JDK 21, JDK 1.8, NiFi 1.28.1,
   Kafka with its KRaft config, Spark 3.2.4, Python with pyspark 3.2.x, and `curl` for the wait loops.
2. Starts the Kafka broker in KRaft mode, formatting the storage the first time, and waits until the broker
   answers on `localhost:9092`.
3. Creates the topic `flights-egypt` if it is not there, and prints the command it ran.
4. Starts NiFi with `JAVA_HOME` on the JDK 21, waits for the UI, and opens the canvas in the browser.
5. Starts the Spark job in its own window with `JAVA_HOME` on the JDK 1.8, using the `spark-submit` line with
   the 3.2.4 connector, and a checkpoint folder that is fresh or reused by an argument.
6. Prints the short list of things a person still has to do.

`scripts\stop.cmd` stops the three in reverse order and says what it stopped. It matches the windows this
project opened by their title, so it does not touch anything else.

**The one-time setup the scripts assume.** The block at the top of `scripts\start.cmd` holds the paths:
`NIFI_HOME`, `KAFKA_HOME`, `JDK21_HOME`, `JDK8_HOME`, `SPARK_HOME`, the Python command, and the checkpoint
folder. Edit that block once per machine. Nothing else in the scripts needs editing.

**What stays manual, and why.** Two steps cannot be scripted away honestly:

- Importing `nifi/template/flights-egypt-nile-delta.xml` and pressing Start on the processors are actions in the
  NiFi UI, and they are also part of what the course asks to be demonstrated, so they are done by hand the first
  time. After that NiFi keeps the flow, so a restart only needs Start.
- The screenshots and the recording are the evidence for the six tests. Taking them by hand is the point, so the
  scripts print the list and leave it there.

**How the scripts were checked.** They have not been run on Windows, and nothing here claims they were. What was
checked: every command they call exists in the Kafka, NiFi and Spark 3.2.4 Windows layouts the course uses
(`kafka-server-start.bat`, `kafka-storage.bat`, `kafka-topics.bat`, `kafka-broker-api-versions.bat`,
`run-nifi.bat`, `spark-submit.cmd`), the connector coordinate matches the Spark version, the topic name and the
bootstrap server match the rest of the repository, and every file they reference exists in it. The first run on
a Windows machine is the real test, and the check step at the top is written to say exactly what is missing if
something is not where the block says it is.

## What the repository contains, and what the team captures

| Item | Status |
| --- | --- |
| The OpenSky response | the body is saved unchanged in `data/fallback/`, with its URL and counts |
| The filter rules and their tests | 14 tests, output in `evidence/` |
| The Kafka topic, the producer and the consumer | Kafka 3.9.0, output in `evidence/` |
| The Spark job over the topic | Spark 3.2.4, four messages in and three rows out, output in `evidence/phase2-evidence.md` |
| The restart test, same checkpoint | the second start printed only the new window |
| The NiFi template | written against the NiFi 1.28.1 template format and checked structurally, **not import tested**; `nifi/REBUILD.md` rebuilds the same flow by hand |
| Canvas, queue and controller service screenshots | **captured by the team** on a machine with NiFi running; the exact screenshots are listed in `docs/tests/` |

`evidence/phase1-evidence.md` states the versions, the commands and the outputs of everything that ran, and
says plainly what did not.

## Data source and attribution

[The OpenSky Network](https://opensky-network.org/), anonymous access, no account and no key. The bounding
box of the card, south 29.5, west 30, north 32, east 33, costs 1 credit per call, and the anonymous
allowance is 400 credits a day, so a five minute poll (288 calls) stays inside it. Research and non
commercial use.

> Data: The OpenSky Network, https://opensky-network.org

---

# رحلة الطيران فوق دلتا النيل

مادة الموضوعات المختارة، أساسيات Hadoop و Apache Spark، شتاء 2026
المشروع رقم 18 من 25: رحلة الطيران فوق دلتا النيل

المشروع يراقب الطائرات التي تحلق فوق القاهرة ودلتا النيل. يطلب NiFi من واجهة OpenSky بيانات الحركة
الجوية لمربع حدود واحد ثابت كل خمس دقائق، ويقسم الاستجابة إلى سجل لكل طائرة، ويحتفظ بالطائرات التي في الجو
فقط، وينشر رسالة JSON واحدة لكل سجل إلى الموضوع `flights-egypt`. يقرأ Spark Structured Streaming هذا
الموضوع، ويحلل كل رسالة بمخطط صريح، ويطبع لكل نافذة خمس دقائق ولكل بلد أصل: عدد الطائرات، ومتوسط
الارتفاع، ومتوسط السرعة.

خطة التسليم على ثلاث مراحل في [PLAN.md](PLAN.md).

## ترتيب التشغيل

1. تشغيل Kafka ثم إنشاء الموضوع بالأمر `./kafka/create-topic.sh`.
2. تشغيل NiFi مع JDK 21 واستيراد القالب `nifi/template/flights-egypt-nile-delta.xml`، أو إعادة بناء
   التدفق من `nifi/REBUILD.md`.
3. تشغيل `InvokeHTTP` وباقي المعالجات، مع إبقاء `GetFile` متوقفا، فهو مسار النسخة المحفوظة.
4. التأكد من الموضوع بمستهلك الطرفية `kafka-console-consumer`.
5. تشغيل مهمة Spark بالأمر المكتوب في القسم الإنجليزي، مع `--packages`.
6. للعرض بدون إنترنت: إيقاف `InvokeHTTP` وتشغيل `GetFile` على الاستجابة المحفوظة.

## ما تم تشغيله فعلا وما يشغله الفريق

المستودع يحتوي على استجابة OpenSky محفوظة، وقواعد التصفية واختباراتها الأربعة عشر، وأمر إنشاء موضوع Kafka،
ومهمة Spark كاملة، ومستندات الاختبارات الستة، ومخرجات التشغيل في `evidence/`. أما قالب NiFi فمكتوب ومتحقق
منه هيكليا ولم يُستورد بعد، وصور الشاشة المطلوبة في التسليم يلتقطها الفريق بالخطوات المكتوبة في `docs/tests/`.

## البيانات والنسب

البيانات من [The OpenSky Network](https://opensky-network.org/)، بدون حساب وبدون مفتاح، والاستخدام
بحثي وغير تجاري. نص النسب الذي يظهر في المخرجات والعرض:

> Data: The OpenSky Network, https://opensky-network.org
