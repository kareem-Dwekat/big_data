# AirSense: Kafka setup and producer connection

This delivery provides Abdulqader Shtaya's Kafka broker setup and topic configuration for integrating Zaid's data producer. Replay tools, consumer verification, and the Spark integration will be delivered separately.

## Start Kafka on Windows

Prerequisites: JDK 21 (`java -version`), PowerShell, Git, `tar.exe`, and an internet connection for the initial Kafka download. Set `JAVA_HOME` to your JDK installation if Java is not on `PATH`.

Run these commands from the project root:

```powershell
.\scripts\start-kafka.ps1
```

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

Each message must keep the original measurement fields: `location_id`, `location`, `sensor_id`, `parameter`, `value`, `unit`, and `timestamp`. Preserve the original timestamp and `null` values; validation and cleaning belong to the processing stage. The broker does not enforce the producer rate.

`127.0.0.1` refers to the computer running the producer. Run Kafka on that same computer for this configuration. Connecting from another computer requires an agreed host address and matching Kafka listener configuration.

The topic must be initialized before producing because automatic topic creation is disabled. Optional Kafka settings can be copied from `.env.example` to a local root `.env`; the scripts read only the Kafka settings. OpenAQ credentials in `python/.env` remain local and must not be committed.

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

The native Windows Kafka setup has been run successfully, including topic creation and inspection and a restart with persisted data. The Docker Compose configuration is provided as an optional alternative and has not been executed on this computer.

Implemented and tested with OpenAI Codex assistance.
