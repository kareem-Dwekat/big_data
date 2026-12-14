# Executed Kafka ingestion verification

Date: 6 December 2026. Platform: Windows 11, Java 21.0.12.1.

## Observed results

| Check | Observed result |
| --- | --- |
| Official Kafka installation | 4.2.2 archive SHA-512 verified; native KRaft broker started |
| Topic initialization | air_quality_raw; 3 partitions; replication factor 1; delete retention 7 days |
| Repeated topic initialization | Succeeded without deleting or recreating the topic |
| Python unit tests | 9 passed |
| IntelliJ Python configuration | Existing .venv registered as Python 3.12 SDK for big_data; Java 21 retained for Spark; diagnostic consumer shows No problems |
| Small controlled-rate replay | 20 delivered / 20 received at configured 300 per minute; exact content comparison passed |
| Full dataset replay | 10,000 delivered / 10,000 received; 0 failed / 0 unsent; 12.266 seconds unthrottled producer time |
| Full dataset integrity | All original measurement fields and timestamps match; 10,000 unique topic/partition/offset tuples |
| Null values | All 623 null values preserved and counted |
| Spark full-dataset smoke test | 10,000 received, 0 malformed, 623 null values |
| Continuous Spark test | Stream started first; then 20 real measurements published and received while the query was running |
| Documented demo.ps1 | Completed successfully: 20 delivered, 20 consumed, 20 received by Spark |
| Kafka stop/restart persistence | End offsets unchanged: partition 0 = 2000, partition 1 = 2000, partition 2 = 6020 |
| Local-only endpoint | Broker reachable at 127.0.0.1:9092 |
| Git credentials handling | python/.env removed from tracking; local file preserved and ignored |

The full-dataset run ID was `8aa647e823524acbb2874b887a49e7c3`. The continuous-stream run ID was `e659c88eea81466f8e2651d30700158d`.

## Reproducibility and provenance

The original 10,000-record measurement file came from the shared repository at `9190aab144d052d72eb7b435adcc32d10217eb9a`. Its Git blob `ef7d54896d66122f43feee090adb5d35db5c3902` exactly matches the upstream file. It was not generated or modified by this contribution. Existing collectors and Zaid's branch were not changed.

Raw execution logs and JSON receipts remain locally under `.local/verification/`, `.local/live-spark.log`, `.local/final-demo.log`, and `.local/broker-restart-result.json`; generated runtime artifacts are intentionally excluded from Git. The submitted delivery bundle includes compact copies of the successful execution evidence.

## Boundaries

Docker Desktop was attempted without elevation and returned `No applicable installer found`; WSL was absent. The optional Compose deployment was reviewed statically but not executed. The tested deployment is native Kafka on Java.

The Spark job is a connection/transport smoke test. Stateful analytics, Bloom Filter evaluation, MongoDB storage, and visualization remain the relevant teammates' integration work. The official course requires MongoDB even though the proposal mentions Parquet.

The inherited API key has not been printed or used in these replay tests. Untracking the file does not remove its old history: the owner must rotate it and coordinate historical cleanup.

OpenAI Codex assisted with implementation, debugging, test execution, and documentation. The student must review and understand the contribution before submission and discussion.

## Producer integration update — 7 December 2026

The actual producer from Zaid is now integrated with sensor keys, configurable pacing, delivery accounting, and the existing diagnostic tools. All 15 unit tests passed. A fresh full run delivered and consumed 10,000 exact original measurements; local Spark received 10,000 with 0 invalid and 623 null values. A separate continuous test started Spark first and then received 20 actual producer messages. See [the stage-two execution record](stage-2-verification.md).

## Spark delivery verification — 11 December 2026

The isolated Spark delivery worktree compiled successfully with the pinned SBT 2.0.12, Scala 2.13.18, Spark 4.2.0 and Java 21. A fresh actual-producer run delivered and independently consumed 10,000 exact original measurements, with matching sensor keys and timestamps. Spark then received all 10,000 with 0 invalid and all 623 null values preserved. Run ID: `cc7ede120be945b38196e481035fd02a`. Logs remain under the delivery worktree's `.local/stage3/`. The combined demo and extended notes remain in the final deferred delivery.
