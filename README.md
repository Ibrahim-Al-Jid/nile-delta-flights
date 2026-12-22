# Flights over the Nile Delta

Selected Topics, Hadoop and Apache Spark Fundamentals, Winter 2026
Project 18 of 25: Flights over the Nile Delta

The project watches the aircraft flying over Cairo and the Nile Delta. A public live source is polled for
the air traffic inside one fixed bounding box, the records are filtered and published to a Kafka topic, and
a streaming job reads that topic and prints readable results to the console: how many aircraft are in the
air per origin country, how high they fly and how fast, per time window. The delivery plan is in
[PLAN.md](PLAN.md).

Data: The OpenSky Network, https://opensky-network.org . The data is used for research and non commercial
work only, and the attribution above is shown in the output and in the presentation.

---

# رحلة الطيران فوق دلتا النيل

مادة الموضوعات المختارة، أساسيات Hadoop و Apache Spark، شتاء 2026
المشروع رقم 18 من 25: رحلة الطيران فوق دلتا النيل

المشروع يراقب الطائرات التي تحلق فوق القاهرة ودلتا النيل. يُسحب مصدر عام مباشر للحركة الجوية داخل مربع
حدود واحد ثابت، ثم تُصفّى السجلات وتُنشر إلى موضوع في Kafka، ويقرأها برنامج معالجة لحظي ويطبع على الطرفية
نتائج واضحة: عدد الطائرات في الجو حسب بلد الأصل، وارتفاعها وسرعتها، لكل نافذة زمنية. خطة التسليم على ثلاث
مراحل في ملف [PLAN.md](PLAN.md).

البيانات: The OpenSky Network، https://opensky-network.org . الاستخدام بحثي وغير تجاري فقط، ونص النسب
أعلاه يظهر في المخرجات وفي العرض.
