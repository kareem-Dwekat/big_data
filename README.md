# WeatherSense

Scala weather ingestion, Kafka/Spark integration, SQL analytics and short-term temperature forecasts for the Big Data Engineering course.

The dataset is synthetic: 175,200 hourly observations for 20 cities in 2025. The project demonstrates data engineering and model evaluation; its outputs are not operational weather forecasts.

## Architecture and responsibilities

WeatherSimulator → JSONL → KafkaProducer → weather.raw → WeatherStreaming → MongoDB → WeatherBatch / WeatherPrediction → dashboard collections.

- Zaid's simulator, producer and streaming application are reused. Producer and streaming changes provide shared configuration, weather validation, isolated diagnostics and repeatable execution.
- Abdulqader's updated work covers SQL analytics, alerts, GBT forecasting/evaluation, saved-model inference, periodic refresh and integration verification.
- Kareem's Bloom filter benchmark, report, saved artifacts and original code history are preserved.
- React/Express are separate teammate applications. Their source is not in this repository. This contribution maintains their MongoDB collection names and existing fields.

No Python or PySpark is used by the WeatherSense commands below. Existing Python files and old AirSense notes remain as legacy contributions.

## Pinned environment

| Component | Version |
|---|---|
| Java | 21 |
| Scala | 2.13.18 |
| Spark Core / SQL / Kafka connector / MLlib | 4.2.0 |
| Kafka Java client | 4.1.2, retained from team main |
| Native Kafka broker | 4.2.2 |
| MongoDB Spark Connector | 11.2.0 |
| MongoDB synchronous Java driver | 5.5.0 |
| Native MongoDB | 8.0.17 |
| SBT | 2.0.12 |
| MUnit, tests only | 1.0.4 |

The team dependency versions were checked on Maven Central. MongoDB documents Connector 11.2 support for Spark 4.0+ and MongoDB 4.2+. Actual Kafka, Spark and MongoDB compatibility is exercised by the integration check.

## Windows setup

Run commands from this repository's root, for example C:\Users\Lenovo\Desktop\big_data.

Requirements: JDK 21, Git, PowerShell and tar.exe. JAVA_HOME can select the JDK. This Windows host already has working Hadoop native support through HADOOP_HOME=C:\hadoop. Other Windows hosts need compatible Hadoop native support for Spark, or can run Spark in Linux/WSL. Native Hadoop binaries are not downloaded from unofficial repositories by these scripts.

    if (-not (Test-Path .env)) { Copy-Item .env.example .env }
    .\scripts\get-dataset.ps1
    .\scripts\start-mongodb.ps1
    .\scripts\start-kafka.ps1
    .\scripts\sbt.ps1 'runMain WeatherHealthCheck'

The existing tracked weather dataset is preserved. The dataset helper invokes the team's Scala simulator only if the default dataset is missing. Native tools are installed under .tools and operational data under .local. MongoDB's official ZIP is checked against its official SHA-256; Kafka's installer verifies SHA-512. No administrator installation or Windows security change is required by the tested setup.

The native broker uses localhost:9092 and topic weather.raw, with three partitions, replication factor one and seven-day retention. Topic initialization is idempotent and does not delete existing messages. MongoDB listens only on loopback at port 27018.

    .\scripts\init-topic.ps1
    .\scripts\stop-kafka.ps1
    .\scripts\stop-mongodb.ps1

Managed stop scripts verify process identity. Existing native data is retained.

## Configuration

Command-line options override process environment variables, which override the local root .env and defaults. Python's legacy python/.env is never required by the Scala pipeline.

| Variable | Default |
|---|---|
| KAFKA_BOOTSTRAP_SERVERS | localhost:9092 |
| KAFKA_TOPIC | weather.raw |
| INGESTION_RATE_PER_MINUTE | 300 messages/minute; 0 disables pacing |
| MONGODB_URI | mongodb://localhost:27018 |
| MONGODB_DATABASE | weathersense |
| WEATHER_DATASET | data/weather_history.jsonl |
| WEATHER_MODEL_PATH | .local/models/weather_gbt |
| WEATHER_CHECKPOINT_ROOT | .local/checkpoints/weather-v2 |
| WEATHER_REFRESH_SECONDS | 15 seconds after a batch cycle |
| WEATHER_FORECAST_REFRESH_SECONDS | 300 seconds; 0 disables inference refresh |

Common options include --bootstrap-servers, --topic, --mongo-uri, --database, --file, --model-path, --checkpoint-root, --timeout-seconds and --report. Run separate programs in separate terminals when observing continuous streaming.

## Producer and exact Kafka verification

    .\scripts\sbt.ps1 'runMain KafkaProducer --dry-run'
    .\scripts\sbt.ps1 'runMain WeatherVerify --limit 20 --rate-per-minute 300'

WeatherVerify starts an independent native Kafka consumer at recorded end offsets, then invokes the existing Scala producer. A unique header isolates the run. It checks payloads, original timestamps, city keys, Kafka offsets, expected duplicates and approximate wall-clock pacing.

The producer validates selected records before connecting. Its key is city_id. The original 17 JSON fields and observation timestamp are preserved. It adds one intentional duplicate per 20 original records by default; use --duplicate-every 0 to disable this. A 20-record test therefore sends 21 messages.

--limit and --start-index select records; --resume-from accepts an optional UTC instant. The old fixed January 13 resume point was removed. Rates are configurable, acknowledgments use acks=all and idempotence is enabled. The JSON report distinguishes delivered, unconfirmed and not_sent messages. An uncertain acknowledgment can already have reached Kafka; application-level deduplication is still necessary. Replaying a file creates new Kafka offsets.

## Spark transport diagnostic

    .\scripts\sbt.ps1 'runMain weathersense.WeatherKafkaSmokeTest --once --timeout-seconds 180'

For an isolated run, pass the run_id printed by WeatherVerify:

    .\scripts\sbt.ps1 'runMain weathersense.WeatherKafkaSmokeTest --once --run-id YOUR_RUN_ID --expected-count 21'

The diagnostic reports invalid messages, wrong keys, records without event IDs, unique event IDs and duplicates separately. Invalid messages produce a failing result unless --allow-invalid is deliberately used for inspection. Every diagnostic has a fresh checkpoint. The previous airsense.KafkaSmokeTest Scala entry point forwards to this weather implementation.

## Continuous processing and normal dashboard data

First terminal:

    .\scripts\sbt.ps1 'runMain WeatherStreaming'

Second terminal:

    .\scripts\sbt.ps1 'runMain KafkaProducer --limit 2000 --rate-per-minute 300'

For faster preparation of simulated historical data, use --rate-per-minute 0. To process already available messages and exit:

    .\scripts\sbt.ps1 'runMain WeatherStreaming --once --timeout-seconds 240'

WeatherStreaming validates the actual weather schema and key. The reading sink combines a Bloom membership check, exact MongoDB verification and an event_id-based upsert. A Bloom false positive does not discard a new reading. On restart, the filter is reconstructed from stored IDs.

A separate query deduplicates within a six-hour event-time watermark and aggregates three-hour city windows. These are stateful Spark operations. Late events can be excluded from aggregates while the valid reading sink remains independent. AvailableNow does not force the final open windows to close. New checkpoints are local and do not reuse the tracked checkpoints from another developer's Kafka cluster.

## Batch analytics

After readings are stored:

    .\scripts\sbt.ps1 'runMain WeatherBatch'

Spark SQL selects the latest reading per city with deterministic tie-breaking. It computes condition counts, averages, extremes, top-ten hottest/coldest rankings and current alerts. Temperatures >=40 C trigger Extreme Heat, <=0 C trigger Freezing Temperature.

latest_weather uses city_id as _id; weather_overview uses _id=overview. Writes replace/upsert these keys, so repeated execution updates existing documents. Rankings and alerts are also available as arrays in the overview document.

## Training, evaluation and saved-model inference

    .\scripts\sbt.ps1 'runMain WeatherPrediction --mode train'
    .\scripts\sbt.ps1 'runMain WeatherPrediction --mode infer'

Training needs sufficient valid history, at least 100 readings by default and nonempty labels for all three horizons. --min-history, --max-iterations and --max-depth can configure training. Missing/insufficient history and missing models produce clear errors.

The GBT model uses current weather, location, known future calendar features and horizon_hours. Targets are actual temperatures at +1, +2 and +3 hours. The 80% chronological cutoff is based on observation time: all training targets precede the cutoff, and test base times begin at or after it. The gap prevents future test labels from entering training.

MAE and RMSE are computed separately for each horizon and compared with a persistence baseline that predicts the current temperature. Improvement is measured, not assumed; GBT can lose to the baseline.

Training saves the model at WEATHER_MODEL_PATH, forecasts in weather_forecasts and metrics in weather_model_metrics. Inference loads a compatible saved model and needs current readings, not another full training history. The committed team model under models/weather_gbt can be selected explicitly with --model-path; default training writes to .local and preserves that tracked model.

Forecast IDs combine city and horizon; metrics use GBT_1, GBT_2 and GBT_3. Repeated inference updates the same forecast documents.

## Periodic dashboard and forecast refresh

    .\scripts\sbt.ps1 'runMain WeatherLiveRefresh --refresh-seconds 15 --forecast-refresh-seconds 300'

A single Spark session and loaded model are reused. Batch analytics repeat after the configured pause; forecasts refresh at their own cadence using inference only. The refresh loop never trains a model.

If the model is absent, batch refresh continues with an explicit model_missing status. Train a model and restart refresh to enable forecasts. Retrain deliberately when desired and restart refresh to load the new model version.

A bounded check exits cleanly after a chosen number of cycles:

    .\scripts\sbt.ps1 'runMain WeatherLiveRefresh --max-cycles 2 --refresh-seconds 1 --forecast-refresh-seconds 1'

Ctrl+C requests shutdown, cancels active jobs and closes the Spark session. Failures are reported per cycle and are reflected in the final result.

## Tests and professor demo

    .\scripts\sbt.ps1 compile test
    .\scripts\demo.ps1
    .\scripts\demo.ps1 -Full

The quick demo verifies 20 original measurements plus one duplicate and reads the same run through Spark. The full check creates unique Kafka topics, a weathersense_it_* database, local model and local checkpoints. It verifies actual writes and duplicate handling, repeated batch upserts, train/test separation, all forecast horizons, saved-model reuse, repeated refresh and explicit failure cases. It does not delete existing databases, messages or files.

Results and logs are stored under .local/weather and .local/weather-tests. Native Scala test results and measured metrics are documented in docs/weathersense-verification.md. The test database is isolated from the normal weathersense database.

## Collections

| Collection | Stable key / purpose |
|---|---|
| weather_readings | event_id; validated observations |
| weather_aggregations | city plus window start |
| latest_weather | city_id; latest reading and alert |
| weather_overview | overview; current statistics, conditions, rankings and alerts |
| weather_forecasts | city plus horizon |
| weather_model_metrics | GBT plus horizon |

## Docker alternative

docker-compose.yml describes Kafka and MongoDB with persistent volumes and loopback host ports:

    docker compose up -d
    docker compose down

Use one deployment on the configured host ports at a time. Host clients use localhost:9092 and localhost:27018; clients in the Compose network use kafka:19092 and mongodb:27017. Docker is not installed on the tested Windows machine, so this deployment is statically reviewed and has not been executed here. Tests used the verified native services.

## Repository and teammate integration

Work is on the existing Abdulqader-Shtaya branch. main was integrated with previous work preserved. The user authorized publication to that branch on 2026-12-14. Integration into main remains subject to the team leader's review; opening a PR requires separate approval.

Legacy Python tools, tracked datasets, tracked models and tracked checkpoints are retained. New runtime output is ignored and stored under .local. The legacy Python helpers use AIRSENSE_KAFKA_TOPIC, default air_quality_raw, to keep old seven-field records separate from weather.raw.

GitHub's Languages bar is calculated from the default branch, main, and updates after changes reach that branch. Publishing this Scala contribution to Abdulqader-Shtaya does not immediately change the main page's percentages. The repository retains the legacy Python source, which continues to contribute to the language statistics alongside the active Scala implementation and PowerShell helpers. See [GitHub's repository-language documentation](https://docs.github.com/en/repositories/managing-your-repositorys-settings-and-features/customizing-your-repository/about-repository-languages).

The team's frontend/backend integration must use the MongoDB outputs above. Their applications are outside this repository. Distributed fault tolerance, operational forecasting accuracy and external dashboard behavior are not established by local checks.

OpenAI Codex assisted with implementation, integration, debugging, testing and documentation. Team members must review and understand the submitted work.

References: [MongoDB Spark Connector compatibility](https://www.mongodb.com/docs/spark-connector/current/), [connector release notes](https://www.mongodb.com/docs/spark-connector/current/release-notes/), [official MongoDB Windows ZIP installation](https://www.mongodb.com/docs/v8.0/tutorial/install-mongodb-on-windows-zip/), [MUnit](https://scalameta.org/munit/docs/getting-started.html), and the supplied course requirements and WeatherSense report.
