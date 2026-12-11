# AirSense: Kafka setup and producer connection

This delivery provides Abdulqader Shtaya's Kafka broker setup, topic configuration, integration with Zaid's saved-measurement producer, and a Kafka-to-Spark Structured Streaming smoke test. The producer supports sensor keys, configurable pacing, delivery reports, and independent verification. The combined demo script and extended discussion notes are scheduled for a later delivery.

## Start Kafka on Windows

Prerequisites: JDK 21 (`java -version`), Python 3.10+, PowerShell, Git, `tar.exe`, and an internet connection for the initial downloads. Set `JAVA_HOME` to your JDK installation if Java is not on `PATH`.

Run these commands from the project root:

```powershell
.\scripts\setup-python.ps1
.\scripts\start-kafka.ps1
```

The Python setup installs the pinned Kafka dependencies into a local `.venv`. If Python is not found automatically, pass `-PythonExe C:\path\to\python.exe` to `setup-python.ps1`.

The script downloads Apache Kafka 4.2.2 from the official Apache archive, verifies its SHA-512 checksum, starts a single local KRaft broker/controller, and creates the topic if needed. ZooKeeper is not required. If Kafka is already listening on port 9092, the script verifies the topic without starting another broker.

To inspect the topic again:

```powershell
.\scripts\init-topic.ps1
```

To stop the broker started by this project:

```powershell
.\scripts\stop-kafka.ps1
```

Kafka binaries stay in `.tools/`; broker data, process information, and logs stay in `.local/kafka/`. Existing broker data is retained when the broker stops and is reused on the next start.

## Connection details for Zaid's producer

| Setting | Value |
| --- | --- |
| Bootstrap servers | `127.0.0.1:9092` |
| Topic | `air_quality_raw` |
| Partitions | `3` |
| Replication factor | `1` |
| Minimum in-sync replicas | `1` |
| Retention | `7 days` |
| Cleanup policy | `delete` |
| Message key | `sensor_id`, encoded as a UTF-8 string |
| Message value | One measurement as UTF-8 JSON |
| Default producer target rate | `300 messages/minute` |

Each message keeps the original measurement fields: `location_id`, `location`, `sensor_id`, `parameter`, `value`, `unit`, and `timestamp`. Original timestamps, negative values, and `null` values are preserved for downstream cleaning. The producer enforces the configured rate; the broker does not enforce it.

`127.0.0.1` refers to the computer running the producer. Run Kafka on that same computer for this configuration. Connecting from another computer requires an agreed host address and matching Kafka listener configuration.

The topic must be initialized before producing because automatic topic creation is disabled. Optional Kafka settings can be copied from `.env.example` to a local root `.env`; the scripts read only the Kafka settings. OpenAQ credentials in `python/.env` remain local and must not be committed.

## Run Zaid's producer

The existing `python/kafka_producer.py` is the sending entry point. Its dataset remains `python/air_quality_measurements.json`; no OpenAQ API key is required to send saved measurements. OpenAQ collectors and the shared dataset are unchanged.

```powershell
# Validate the full dataset before opening a Kafka connection.
.\.venv\Scripts\python.exe python\kafka_producer.py --dry-run

# Small streaming run at 300 measurements/minute.
.\.venv\Scripts\python.exe python\kafka_producer.py --limit 20 --rate-per-minute 300

# Full dataset at 300/minute: approximately 33 minutes for 10,000 measurements.
.\.venv\Scripts\python.exe python\kafka_producer.py --rate-per-minute 300
```

Use `--file`, `--start-index`, and `--limit` to select records. Use `--bootstrap-servers` and `--topic` to override the connection. The rate defaults to `INGESTION_RATE_PER_MINUTE` or 300; `0` disables the artificial delay for throughput testing. Negative and nonfinite rates are rejected. Pacing starts after connecting and avoids catch-up bursts after a slow acknowledgment.

Each record is keyed by its UTF-8 `sensor_id` and serialized as UTF-8 JSON. The producer uses `acks=all`, idempotent retries, and bounded timeouts. On failure it stops sending and reports `delivered`, `failed`, and `not_sent`; incomplete runs exit nonzero. Reports are written under `.local/`. A failed or interrupted unconfirmed message can already have reached Kafka, so these counters do not claim end-to-end exactly-once delivery. Sending the dataset again creates another application replay.

## Verify delivery and sensor keys

```powershell
# Starts an independent consumer before running the actual producer.
.\.venv\Scripts\python.exe python\kafka_verify.py --count 20 --rate-per-minute 300

# Full exact comparison without artificial delay.
.\.venv\Scripts\python.exe python\kafka_verify.py --count 0 --rate-per-minute 0

# Unit tests for serialization, pacing, validation, and failure handling.
.\.venv\Scripts\python.exe -m unittest discover -s python\tests -v
```

The verifier checks full JSON content, original timestamps, sensor keys, unique Kafka offsets, delivery counts, and pacing using Kafka message timestamps. A unique `airsense-run-id` header isolates the run without changing its JSON. Diagnostic consumers use independent groups and do not commit offsets or interfere with Spark. JSONL receipts and reports stay in `.local/verification/<run-id>/`.

For a full controlled-rate verification at 300/minute, add `--timeout-seconds 2100` to `--count 0 --rate-per-minute 300`.

To inspect older messages separately:

```powershell
.\.venv\Scripts\python.exe python\kafka_consumer_check.py --from-beginning --max-messages 20 --timeout-seconds 60
```

The diagnostic consumer reports messages whose keys do not match `sensor_id`, including older unkeyed messages. The isolated verifier checks only the newly produced run.

## Read measurements with Spark

The shared Scala version remains 2.13.18 and Spark remains 4.2.0. `build.sbt` adds the matching Spark SQL and Kafka connector dependencies. `scripts/sbt.ps1` uses Java 21 and downloads the pinned SBT 2.0.12 launcher when needed; no global SBT installation is required. JVM processes run separately with UTF-8 output.

A symbolic-link cache warning on Windows was informational in the verified SBT build; it completed successfully using the cache fallback.

For an isolated producer-to-Spark check, start Kafka, send a small verified run, and read that run's messages:

```powershell
.\scripts\start-kafka.ps1
.\.venv\Scripts\python.exe python\kafka_verify.py --count 20 --rate-per-minute 300
$run = Get-Content .local\verification\latest.json -Raw | ConvertFrom-Json
.\scripts\sbt.ps1 "runMain airsense.KafkaSmokeTest --once --run-id $($run.run_id) --expected-count 20 --timeout-seconds 180"
```

To observe continuous ingestion, open two terminals in the project root. Start Spark in the first:

```powershell
.\scripts\sbt.ps1 'runMain airsense.KafkaSmokeTest --timeout-seconds 60'
```

Then publish saved measurements from the second:

```powershell
.\.venv\Scripts\python.exe python\kafka_producer.py --limit 20 --rate-per-minute 300
```

`KafkaSmokeTest.scala` reads `air_quality_raw`, parses the original seven fields, and displays records plus their Kafka partition and offset. It preserves original timestamps and null readings. The final `AIRSENSE_SPARK_RESULT` line reports received, malformed, and null-value counts. `--expected-count` fails the process on a count mismatch; `--once` processes the available records and exits.

Each run gets an isolated checkpoint under `.local/checkpoints/`. Use `--checkpoint` to resume a particular query. Initial offsets apply to a new checkpoint. The optional `--run-id` header filter selects an isolated diagnostic run; without it Spark reads all runs.

Karim can reuse `airsense.KafkaSmokeTest.readMeasurements(spark, config)` for his processing. This connection test uses console output; stateful analytics, Bloom Filter evaluation, MongoDB storage, and visualization remain the team's subsequent integration work.

The tested Windows host already has compatible Hadoop native support configured through `HADOOP_HOME`. Other Windows hosts may need compatible native Hadoop support, or can run Spark in Linux/WSL. Broker and Spark clients use `127.0.0.1:9092` when running on the same host. See `src/main/resources/log4j2.properties` for Spark logging settings.

## Optional Docker Compose setup

If Docker is available, use Compose as an alternative to the native scripts:

```powershell
docker compose up -d
```

Compose starts Kafka and initializes the same topic. A producer running on the host uses `127.0.0.1:9092`; a producer in the same Compose network uses `kafka:19092`. Choose one broker setup at a time because both use host port 9092.

```powershell
docker compose down
```

The named Kafka data volume is retained by this command.

## Validation

The native Windows Kafka setup, actual producer, and independent consumer were executed successfully: 10,000 measurements matched exactly, including their timestamps, sensor keys, and 623 null values. All 15 unit tests passed. Controlled-rate sending and a real broker-connection failure were also checked. Spark received all 10,000 records and a separate live stream of 20 records. The Spark connection test source is now included in this delivery. See [the stage-two execution record](docs/stage-2-verification.md) for those earlier checks. The Docker Compose alternative has not been executed on this computer.

On 11 December 2026, the Spark delivery was compiled and tested from its own delivery worktree against 10,000 newly published measurements. Spark reported `received=10000 invalid=0 missing_values=623` for run `cc7ede120be945b38196e481035fd02a`.

Implemented and tested with OpenAI Codex assistance.
