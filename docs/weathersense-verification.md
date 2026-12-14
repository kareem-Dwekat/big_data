# WeatherSense local verification — 2026-12-14

These are executed results from Abdulqader-Shtaya on Windows. They are not a claim that external dashboard applications or a distributed deployment were tested.

## Environment and reproducibility

- Java 21; Scala 2.13.18; SBT 2.0.12.
- Spark Core/SQL/Streaming/MLlib 4.2.0, Kafka Java client 4.1.2.
- Native Kafka broker 4.2.2 at localhost:9092; topic weather.raw, three partitions.
- Native MongoDB 8.0.17 at localhost:27018; MongoDB Spark Connector 11.2.0 and synchronous driver 5.5.0.
- Existing Hadoop native support at HADOOP_HOME=C:\hadoop was used.
- No Python/PySpark runtime was invoked by the WeatherSense programs.
- Docker is absent. Compose YAML/services/topic were checked statically; containers were not run.

From the repository root in PowerShell:

    .\scripts\start-mongodb.ps1
    .\scripts\start-kafka.ps1
    .\scripts\sbt.ps1 compile test
    .\scripts\sbt.ps1 'runMain KafkaProducer --dry-run'
    .\scripts\demo.ps1
    .\scripts\demo.ps1 -Full

The full check creates new topics, MongoDB databases, checkpoints and a model directory using a UUID. It does not drop databases, truncate topics or delete previous artifacts. Successful reruns have different IDs. Retained isolated data consumes local disk until explicitly cleaned by its owner.

## Executed Scala and integration results

Compilation succeeded. The final test invocation passed **18 MUnit tests, zero failures**. The dry run validated all **175,200** existing JSONL observations.

Final full integration ID: e49174f515dd424eb761a14e69952b0d.
Database: weathersense_it_e49174f515dd424eb761a14e69952b0d.
The runner completed **13 checks** with complete=true and ok=true.

| Check | Observed result |
|---|---|
| Default services | Kafka topic weather.raw accessible; MongoDB ping succeeded |
| Small native producer/consumer | 20 originals + 1 intentional duplicate; 21 unique Kafka offsets; original payloads/timestamps and city keys matched |
| Pacing | 21 sends at 300 messages/minute spanned 4.061 seconds |
| Producer → Spark | 21 received, 20 unique events, 1 duplicate, 0 invalid, 0 key errors |
| Invalid input | Wrong key and malformed JSON both detected: 2 invalid, 1 key error, 1 record without event_id, 0 duplicates |
| Historical delivery | 2,000 originals + 100 intentional duplicates; 2,100 acknowledged deliveries |
| Stateful streaming | 2,000 stored readings; 100 duplicates; 620 closed three-hour windows, each containing 3 unique hourly readings |
| Replay with separate checkpoints | 2,100 duplicate messages; 0 new reading documents |
| Repeated SQL batch | 20 latest-city documents and 1 overview after repeated execution |
| Training/evaluation/model reuse | 4,680 training examples, 1,080 test examples; 60 forecasts; 3 metric documents; saved-model fingerprint unchanged by inference |
| Inference with current data only | 20 current observations in a separate database produced 60 forecasts without training |
| Periodic refresh | 2 batch cycles, 2 inference runs, 0 failures; model fingerprint and output cardinalities unchanged |
| Explicit failure paths | Missing history and missing model rejected; unavailable broker recorded 0 delivered, 1 unconfirmed and 1 not_sent |

The invalid-input diagnostic and unavailable-broker producer report intentionally contain ok=false. The enclosing check passes only when these failures are detected and accounted for correctly.

## Forecast quality and leakage check

This bounded integration uses 100 simulated hours per city, rather than claiming a full-year performance benchmark. GBT defaults: 30 iterations, max depth 5, seed 42, one model with horizon_hours among its features.

| Horizon | Samples | GBT MAE (C) | GBT RMSE (C) | Persistence MAE (C) | Persistence RMSE (C) |
|---|---:|---:|---:|---:|---:|
| +1 hour | 380 | 0.9284 | 1.1692 | 0.8955 | 1.0954 |
| +2 hours | 360 | 1.1395 | 1.4509 | 1.4504 | 1.7691 |
| +3 hours | 340 | 1.2953 | 1.6609 | 1.9987 | 2.4089 |

The baseline wins at +1 hour; GBT wins at +2 and +3 hours in this dataset. No claim is made about real-world forecasting quality. Measured training time for this run was 13.746 seconds and varies by machine.

- Chronological cutoff: 2025-01-04T07:12:00Z.
- Latest training target: 2025-01-04T07:00:00Z, strictly before the cutoff.
- Earliest test base observation: 2025-01-04T08:00:00Z, after the cutoff.
- All three horizons have nonempty training and test labels.
- Feature columns exclude the future temperature label.

## Additional executed checks

- The rewritten native PowerShell quick demo succeeded separately on an isolated weather.raw.demo.* topic: 21 received, one duplicate and zero invalid/key errors.
- All 12 PowerShell scripts passed syntax parsing.
- Compose YAML parsed with SnakeYAML; expected services and weather.raw initialization were confirmed. Docker execution remains untested.
- A direct Java WeatherLiveRefresh process was interrupted with real Ctrl+C while waiting after one successful batch cycle. It wrote graceful-shutdown.json with cycles=1, ok=true, zero failures and forecasts disabled, then exited; no matching Java process remained. The terminal reported exit 1 for the interruption. This is not a test of interrupting an in-flight database write.
- The legacy Python regression suite passed 15 tests after its default topic was isolated through AIRSENSE_KAFKA_TOPIC. Those legacy tests are separate from the native WeatherSense runtime.
- git diff --check passed. Existing tracked data/, models/ and checkpoints/ have no implementation changes.
- At the end of the local validation, before publication was authorized, remote Abdulqader-Shtaya was f19fd3de0e1f95530d47bd768f5ac555ebc66e41. The user subsequently authorized pushing the tested contribution to that branch on 2026-12-14. Integration into main and opening a PR remain separate actions.

## Local evidence

Operational evidence is intentionally ignored by Git:

- .local/weather-final-validation.log: final Scala tests, full dataset validation and full integration.
- .local/weather/integration-latest.json: machine-readable final integration result.
- .local/weather-tests/e49174f515dd424eb761a14e69952b0d/results.json: run-specific evidence.
- .local/weather-tests/e49174f515dd424eb761a14e69952b0d/model: the actual trained test model.
- .local/weather-demo.log: successful native quick demo.
- .local/weather-shutdown.log and .local/weather/graceful-shutdown.json: direct Ctrl+C check.
- .local/legacy-python-tests.log: retained legacy regression results.

The ordinary weathersense database is separate from these test databases. Populate its weather_readings through WeatherStreaming before running its batch/training commands.

## Limits and teammate integration

The React/Express source is outside this repository and its screens were not tested. Teammates should verify the documented MongoDB collections against their API. Kafka uses a single local broker with replication factor one; local checks do not establish cluster failover or production reliability.

The last event-time windows can remain open behind the six-hour watermark after a finite replay; this is expected. Historical ingestion and event-time lag must be explained when presenting aggregation counts.

Forecast refresh reuses the model loaded at startup. After deliberate retraining, restart the refresh application to load the new model. Automatic retraining, real weather feeds and operational forecast calibration are outside this contribution.
