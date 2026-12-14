# مراجعة تسليم WeatherSense — عبد القادر شتاية

تاريخ التحقق: 14 ديسمبر 2026. المشروع المحلي C:\Users\Lenovo\Desktop\big_data، والبرانش Abdulqader-Shtaya.

## 1. المشكلة قبل التعديل

تغير المشروع من AirSense إلى WeatherSense، بينما بقيت أدوات تكامل Python وتشخيص Kafka بمخطط جودة الهواء القديم. كان البرانش المحلي مختلفًا عن main. إعدادات البرامج متكررة، والـProducer فيه نقطة استئناف ثابتة، وإعادة تشغيل التحديث كانت تنشئ جلسات Spark وتعيد أعمالًا مكلفة.

كانت برامج Scala الخاصة بالمحاكاة والإنتاج والمعالجة والتحليل والتنبؤ موجودة بالفعل من الفريق. أعدنا استخدامها وحسّنا التكامل والتحقق، بدل إنشاء منتج أو pipeline ثانية. تم جعل التدريب واستخدام النموذج عمليتين منفصلتين، وتشديد الفصل الزمني وقياس النتائج فعليًا لكل أفق.

تم دمج origin/main محليًا داخل برانش عبد القادر. merge commit المحلي الأول: 1bcc1054e70add14f59d24d3847a4b762e5750ec. بعد انتهاء المراجعة والاختبار، طلب المستخدم نشر التعديلات على برانشه بتاريخ 14 ديسمبر 2026. يُحفظ تاريخ العمل المحلي قبل النشر بنسخة Git محلية، وتربط دفعة النشر البرانش المنشور وmain معًا مع الحفاظ على نفس شجرة الملفات المختبرة.

## 2. وظائف Python التي أصبح لها مسار Scala

| الوظيفة السابقة | التنفيذ الحالي |
|---|---|
| قراءة الإعدادات والبيئة | WeatherConfig وPowerShell common |
| قراءة البيانات والتحقق من القياسات | WeatherContract، بمخطط الطقس الفعلي ذي 17 حقلًا |
| إرسال Kafka مع مفتاح وتحديد سرعة | KafkaProducer الموجود بعد تحسينه باستخدام Kafka Java API |
| فحص Consumer مستقل والمحتوى والسرعة والتكرار | WeatherVerify |
| فحص Spark والـJSON والمفاتيح والتقارير | WeatherKafkaSmokeTest |
| أدوات الديمو والتحقق | SBT وscripts/demo.ps1 والاختبار Scala الكامل |

المولد الجديد كان Scala أصلًا؛ لم ننسبه لأنفسنا ولم نولد بيانات طقس عبر Python. احتفظنا بملفات Python القديمة. التعديل الوحيد اللازم فيها فصل AIRSENSE_KAFKA_TOPIC عن topic الطقس، لمنع خلط المخططين.

## 3. جميع الملفات المعدلة والجديدة ووظائفها

المسارات التالية نسبة إلى جذر المشروع المذكور أعلاه. القائمة تشمل تغييرات التنفيذ بعد merge فقط؛ ملفات الفريق التي دخلت من main محفوظة في merge وتاريخه.

| الملف | الحالة | الغرض |
|---|---|---|
| .env.example | معدل | قيم موحدة لـKafka وMongoDB والبيانات والنموذج والتحديث |
| .gitignore | معدل | تجاهل النواتج الجديدة، مع إبقاء البيانات والنماذج والـcheckpoints المتتبعة |
| README.md | معدل | تشغيل Windows، الإعدادات، المعمارية، البرامج، الاختبارات وحدودها |
| build.sbt | معدل | الحفاظ على إصدارات الفريق، تثبيت MLlib وMUnit وضبط ذاكرة التشغيل |
| docker-compose.yml | معدل | بديل Kafka/MongoDB، تخزين مستمر، وفحص صحة وتهيئة weather.raw |
| python/kafka_common.py | معدل | إبقاء أدوات AirSense على air_quality_raw عبر AIRSENSE_KAFKA_TOPIC |
| scripts/common.ps1 | معدل | إعدادات ومسارات وأدوات Java/Kafka/MongoDB المشتركة |
| scripts/demo.ps1 | معدل | ديمو native Scala صغير أو فحص تكامل كامل مع -Full |
| scripts/get-dataset.ps1 | معدل | استخدام ملف الطقس الموجود وتشغيل محاكي Scala فقط عند فقدانه |
| scripts/init-topic.ps1 | معدل | تهيئة weather.raw بطريقة قابلة للتكرار دون حذف الرسائل |
| scripts/sbt.ps1 | معدل | تشغيل SBT بـJava وUTF-8 وحد ذاكرة مناسب |
| scripts/setup-mongodb.ps1 | جديد | تنزيل ZIP رسمي وفحص SHA-256 واستخراج MongoDB محليًا |
| scripts/start-mongodb.ps1 | جديد | تشغيل MongoDB مخفيًا على loopback مع حفظ البيانات تحت .local |
| scripts/stop-mongodb.ps1 | جديد | إيقاف العملية المسجلة بعد التحقق من هويتها |
| src/main/scala/KafkaProducer.scala | معدل | مفتاح المدينة، الحفاظ على JSON/الوقت، تحديد السرعة والتكرار والتسليم المؤكد |
| src/main/scala/WeatherStreaming.scala | معدل | قراءة مخطط الطقس والتحقق، Bloom مع فحص دقيق، upsert ونوافذ stateful منفصلة |
| src/main/scala/WeatherBatch.scala | معدل | أحدث قراءة، إحصاءات SQL، ترتيب المدن، تنبيهات وتخزين ثابت المفاتيح |
| src/main/scala/WeatherPrediction.scala | معدل | أهداف +1/+2/+3، تقسيم زمني، GBT، مقاييس ومقارنة baseline، حفظ واستخدام النموذج |
| src/main/scala/WeatherLiveRefresh.scala | معدل | جلسة Spark واحدة، فترات مستقلة للتحليل والتوقعات، معالجة أخطاء وإيقاف |
| src/main/scala/airsense/KafkaSmokeTest.scala | معدل | اسم تشغيل متوافق يحول إلى تشخيص الطقس نفسه |
| src/main/scala/WeatherHealthCheck.scala | جديد | فحص Kafka والـtopic واتصال MongoDB |
| src/main/scala/WeatherVerify.scala | جديد | Consumer مستقل يقارن القيم والمفاتيح والأوقات والأعداد والسرعة |
| src/main/scala/weathersense/WeatherConfig.scala | جديد | إعدادات مشتركة وأولوية CLI ثم البيئة ثم .env |
| src/main/scala/weathersense/WeatherContract.scala | جديد | مخطط JSON، التحقق، قراءة JSONL وإضافة بيانات Kafka/وقت الحدث |
| src/main/scala/weathersense/WeatherJson.scala | جديد | قراءة JSON والتقارير ومقارنة المحتوى |
| src/main/scala/weathersense/WeatherKafkaSmokeTest.scala | جديد | تشخيص Structured Streaming محدود الوقت وقابل لإعادة الإنتاج |
| src/main/scala/weathersense/WeatherSupport.scala | جديد | أدوات Kafka/MongoDB وجلسة Spark المشتركة |
| src/test/scala/WeatherContractSuite.scala | جديد | اختبارات الإعدادات والمخطط والمفاتيح والبيانات والتكرار |
| src/test/scala/WeatherAnalyticsSuite.scala | جديد | اختبارات SQL والتنبيهات والأهداف والفصل الزمني ووقف التحديث |
| src/test/scala/WeatherIntegrationCheck.scala | جديد | 13 فحصًا حقيقيًا باستخدام Kafka وSpark وMongoDB وMLlib |
| docs/weathersense-verification.md | جديد | دليل الاختبارات المنفذة والأرقام والقيود |
| docs/weather-discussion-ar.md | جديد | شرح عربي تفصيلي للتحضير للمناقشة |
| docs/weather-review.md | جديد | هذه المراجعة وقائمة الملفات وخطة التسليم |

لم يتغير WeatherSimulator أو BloomFilterEvaluation في هذه الدفعة. ملف .env محلي وغير متتبع؛ الأدوات وقواعد الاختبار والنماذج الناتجة والسجلات داخل .tools/.local ولا تدخل في الدفعة.

## 4. المعمارية وتدفق البيانات

WeatherSimulator يكتب JSONL محاكى، ثم KafkaProducer يقرأه ويضع city_id كمفتاح في weather.raw على localhost:9092.

WeatherStreaming يقرأ بواسطة Spark Structured Streaming، يتحقق من العقد، ويكتب القراءات الفريدة في MongoDB على localhost:27018. مسار ثان داخل نفس البرنامج يزيل التكرار ضمن watermark ست ساعات ويحسب نوافذ ثلاث ساعات. لكل مسار checkpoint مستقل.

WeatherBatch يقرأ weather_readings بواسطة MongoDB Spark Connector، ويكتب latest_weather وweather_overview بمفاتيح ثابتة. WeatherPrediction يتدرب على التاريخ ويحفظ GBT، ثم يستخدم النموذج لإنتاج weather_forecasts وweather_model_metrics. WeatherLiveRefresh يعيد التحليل ويستخدم النموذج المحفوظ دوريًا دون إعادة تدريب.

WeatherVerify وWeatherKafkaSmokeTest أدوات تحقق من نفس المسار، وليسا بديلين عن منتج زيد ومعالجته. واجهة الفريق وbackend يقرآن مجموعات MongoDB؛ مصدرهما خارج هذا المستودع.

## 5. نتائج التشغيل الفعلية

- تجميع Scala ناجح و18 اختبار MUnit ناجحة دون فشل.
- التحقق من 175200 قراءة من ملف السنة كاملًا.
- 13 فحص تكامل ناجحة، run_id=e49174f515dd424eb761a14e69952b0d.
- 20 قراءة مع نسخة مقصودة: وصلت 21 رسالة إلى Consumer ثم Spark بنفس المفاتيح والبيانات والأوقات.
- رسالتان مخالفتان: كشف JSON المشوه والمفتاح الخطأ؛ لم نحسب الرسالة بلا معرف كتكرار.
- تاريخ التجربة: 2100 رسالة → 2000 قراءة فريدة، 100 تكرار و620 نافذة مغلقة.
- إعادة المعالجة لم تضف قراءات مكررة. إعادة batch أبقت 20 وثيقة للمدن وواحدة للملخص.
- تدريب GBT على 4680 مثالًا، اختبار على 1080؛ حفظ 60 توقعًا وثلاث وثائق مقاييس.
- inference من 20 قراءة حالية فقط أعطى 60 توقعًا. بصمة ملفات النموذج لم تتغير.
- التحديث نفذ دورتين بتحليل وتوقعات دون إعادة تدريب أو تكرار وثائق.
- Ctrl+C حقيقي أوقف عملية تحديث أثناء انتظارها بعد دورة ناجحة، وكتب تقريرًا دون أخطاء. لم نختبر المقاطعة خلال كتابة MongoDB.
- رفض غياب التاريخ وغياب النموذج، وتوثيق فشل بروكر غير متاح بدل ادعاء التسليم.
- الديمو PowerShell الجديد نجح، و12 سكربت اجتازت تحليل الصياغة، و15 اختبارًا قديمًا لـPython نجحت.
- Compose اجتاز قراءة YAML وفحص المكونات؛ Docker غير مثبت ولم نشغّل الحاويات.

| الأفق | MAE النموذج | RMSE النموذج | MAE persistence | RMSE persistence |
|---|---:|---:|---:|---:|
| ساعة | 0.9284 | 1.1692 | 0.8955 | 1.0954 |
| ساعتان | 1.1395 | 1.4509 | 1.4504 | 1.7691 |
| ثلاث ساعات | 1.2953 | 1.6609 | 1.9987 | 2.4089 |

الوحدة درجة مئوية. baseline أفضل عند ساعة واحدة في هذه التجربة، والنموذج أفضل عند ساعتين وثلاث. الاختبار استخدم 100 ساعة محاكاة لكل مدينة، وهذه ليست دقة طقس حقيقي. تفاصيل الأدلة في weathersense-verification.md.

## 6. أوامر Windows المطلوبة

نفذ من PowerShell داخل جذر المشروع:

    Set-Location 'C:\Users\Lenovo\Desktop\big_data'
    .\scripts\start-mongodb.ps1
    .\scripts\start-kafka.ps1
    .\scripts\sbt.ps1 compile test
    .\scripts\sbt.ps1 'runMain WeatherHealthCheck'
    .\scripts\demo.ps1
    .\scripts\demo.ps1 -Full

لتعبئة قاعدة weathersense العادية، يمكن إرسال عينة كافية ثم معالجتها. هذه الأوامر تكتب بيانات وتحديثات محلية ولا تحذف البيانات الموجودة:

    .\scripts\sbt.ps1 'runMain KafkaProducer --limit 2000 --rate-per-minute 0'
    .\scripts\sbt.ps1 'runMain WeatherStreaming --once --timeout-seconds 240'
    .\scripts\sbt.ps1 'runMain WeatherBatch'
    .\scripts\sbt.ps1 'runMain WeatherPrediction --mode train'
    .\scripts\sbt.ps1 'runMain WeatherPrediction --mode infer'
    .\scripts\sbt.ps1 'runMain WeatherLiveRefresh --refresh-seconds 15 --forecast-refresh-seconds 300'

للعرض المستمر شغل Producer وWeatherStreaming وWeatherLiveRefresh في طرفيات منفصلة. يمكن تحديد --max-cycles 2 لتحديث محدود. ملفات السنة والـcheckpoints القديمة محفوظة؛ الإعدادات الجديدة تحت .local.

لإعادة فحص نواتج التجربة المنفذة فعليًا دون تعبئة القاعدة العادية:

    .\scripts\sbt.ps1 'runMain WeatherBatch --database weathersense_it_e49174f515dd424eb761a14e69952b0d'
    .\scripts\sbt.ps1 'runMain WeatherPrediction --mode infer --database weathersense_it_e49174f515dd424eb761a14e69952b0d --model-path .local/weather-tests/e49174f515dd424eb761a14e69952b0d/model'

## 7. ما بقي وما لم نختبره

الجزئية المحلية المطلوبة منفذة ومختبرة. لم يتم تشغيل واجهة React/Express لأنها خارج هذا المستودع، ويحتاج الفريق مراجعة API مقابل المجموعات الموثقة. Docker غير مثبت؛ المسار المختبر native Windows. نقل التشغيل إلى Windows آخر يحتاج Java 21 ودعم Hadoop مناسبًا؛ السكربتات لا تنزل winutils من مصادر غير رسمية.

هذه بيانات محاكاة وتحقق محلي ببروكر واحد. لا ندعي تحمل أعطال cluster أو جودة توقعات حقيقية. النموذج المحفوظ يحمله التحديث مرة؛ بعد إعادة التدريب أعد تشغيل التحديث. آخر النوافذ قد تبقى مفتوحة خلف watermark عند انتهاء إعادة ملف محدود.

لم نحذف قواعد أو رسائل أو ملفات بيانات قديمة. تتراكم قواعد الاختبار المعزولة محليًا، وأي تنظيف لاحق يحتاج قرارًا واضحًا.

## 8. Git والمراجعة

برانش العمل الحالي Abdulqader-Shtaya. origin/main عند 3ff9170bb56db0bc46cf33f7bdb88f9d9d20ec47 دخل في merge المحلي. البرانش المنشور ما زال عند f19fd3de0e1f95530d47bd768f5ac555ebc66e41.

الموافقة الجديدة تسمح بالنشر على Abdulqader-Shtaya فقط. لا تشمل دمج main أو فتح PR أو تعديل برانش زميل أو إنشاء remote branch جديد أو force-push. تُنشر دفعة بوالدين هما رأس البرانش المنشور وorigin/main، دون نشر سلسلة الدفعات المحلية التجريبية القديمة. تبقى تلك السلسلة محفوظة محليًا.

شريط Languages الظاهر في صفحة المستودع يعتمد main. قراءة GitHub قبل نشر هذه الدفعة أعطت 42044 بايت Scala و34624 Python و9238 PowerShell، أي نحو 49% Scala؛ صورة 1% قديمة. التقدير المحلي للملفات الجديدة نحو 60% Scala، وهو تقدير بالحجم وليس نتيجة Linguist رسمية. تتغير النسبة الرئيسية بعد مراجعة كريم ودمج الدفعة في main. ملفات Python التاريخية محفوظة وتبقى محسوبة ضمن اللغات إلى جانب كود Scala الحالي وأدوات PowerShell.

    git status --short
    git diff --stat
    git diff -- src/main/scala/WeatherBatch.scala src/main/scala/WeatherPrediction.scala src/main/scala/WeatherLiveRefresh.scala

مراجعة تاريخ الـmerge والدفعات المحلية السابقة ضرورية قبل تحديد الدفعة التي ستُنشر لاحقًا؛ هذه المراجعة لا تمنح إذنًا بالنشر.

## 9. عنوان commit ووصف PR مقترحان فقط

Commit title:

    feat(weathersense): migrate diagnostics and complete Scala analytics

PR title:

    Complete native Scala WeatherSense analytics and integration checks

PR body:

WeatherSense replaced AirSense, but the previous integration utilities still used the air-quality contract. This change reuses the team's Scala producer and streaming pipeline with shared weather configuration, city-key validation, bounded native Kafka/Spark diagnostics and reproducible Windows commands.

It completes repeatable SQL dashboard writes, GBT forecasting for +1/+2/+3 hours with chronological separation and per-horizon persistence comparisons, and periodic dashboard/inference refresh using one Spark session and a saved model. Existing datasets, models, checkpoints and legacy source are preserved.

Validation: Scala compilation; 18 MUnit tests; validation of all 175,200 JSONL observations; 13 real isolated Kafka/Spark/MongoDB integration checks; independent native quick demo; actual Ctrl+C shutdown while idle; PowerShell syntax checks. The integration verified 2,000 unique stored observations, 620 closed windows, repeatable 20-city/one-overview writes, 60 forecasts and three metric documents. GBT outperformed persistence at two/three hours, while persistence won at one hour.

Limitations: Docker containers and the separate React/Express applications were not executed. Tests use synthetic data and a single local Kafka broker. See docs/weathersense-verification.md for evidence and scope.

OpenAI Codex assisted with implementation, debugging, testing and documentation.

## 10. شرح المناقشة

اقرأ docs/weather-discussion-ar.md للشرح التفصيلي. يجب أن تستطيع شرح مفتاح المدينة، الفرق بين وقت الحدث والوصول، Bloom مقابل الفحص الدقيق، الـwatermark، سبب مفاتيح upsert، منع التسريب الزمني، MAE/RMSE، baseline، والفرق بين التدريب وinference. اشرح الأرقام كما هي، بما فيها تفوق baseline عند ساعة، واذكر استخدام المساعدة بالذكاء الاصطناعي.
