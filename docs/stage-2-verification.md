# Producer integration verification — 7 December 2026

This delivery extends Zaid's `python/kafka_producer.py` from upstream commit `d731f1a` instead of publishing another sending implementation. The OpenAQ collectors, original dataset, and Zaid's branch were preserved. The existing local `kafka_replay.py` forwards to this producer and is deferred with the local Spark demo files.

## Executed checks

| Check | Observed result |
| --- | --- |
| Fresh Python setup | Local virtual environment created; pinned Kafka Python dependencies installed |
| Unit tests | 15 passed: UTF-8/schema preservation, keys, pacing after connection/metadata delays, invalid input, interruption and failure accounting |
| Full dataset validation | 10,000 original measurements validated before connecting |
| Actual producer + independent consumer | 10,000 delivered / 10,000 received; 0 invalid; unique offsets; exact original JSON and timestamps |
| Sensor keys | Every received key matched its measurement's sensor_id |
| Null readings | All 623 original null values preserved |
| Controlled-rate test | 20 delivered / 20 received at configured 300/minute; timestamp span 3.789 seconds for a nominal 3.8-second span |
| Broker unavailable | Process exited 1; 0 delivered; both selected records reported unsent |
| Local Spark full dataset | 10,000 received; 0 malformed; 623 null values |
| Local continuous Spark | Query started first; actual producer then sent 20 records; Spark received all 20; 0 malformed |

Full-data run: `c051aa2cc69a44e3a5d6bbde8e422ff4`. Continuous-stream run: `49d63636c0d441289c69653cf1c75e1c`.

Exact observed Spark summaries:

```text
AIRSENSE_SPARK_RESULT received=10000 invalid=0 missing_values=623 run_id=c051aa2cc69a44e3a5d6bbde8e422ff4
AIRSENSE_SPARK_RESULT received=20 invalid=0 missing_values=0 run_id=49d63636c0d441289c69653cf1c75e1c
```

The counted verification invokes `kafka_producer.py`. It starts its consumer before producing and isolates messages using a unique header. Full throughput validation uses rate 0; the controlled-rate test uses 300/minute. Kafka timestamps have millisecond resolution and can differ modestly from the monotonic pacing clock.

## Reproduce the published producer checks

From the project root on Windows with JDK 21 and Python 3.10+:

```powershell
.\scripts\setup-python.ps1
.\scripts\start-kafka.ps1
.\.venv\Scripts\python.exe python\kafka_producer.py --dry-run
.\.venv\Scripts\python.exe python\kafka_verify.py --count 20 --rate-per-minute 300
.\.venv\Scripts\python.exe python\kafka_verify.py --count 0 --rate-per-minute 0
.\.venv\Scripts\python.exe -m unittest discover -s python\tests -v
```

Raw execution reports, receipts and logs are kept locally under `.local/verification/` and `.local/stage2-tests/`, and are excluded from Git.

## Delivery boundary

This batch publishes producer integration, the diagnostic consumer, exact verification, Python setup, tests and documentation. Spark source, its SBT build changes and the combined demo remain local for a later reviewed batch. The Spark results above are from the already prepared local implementation, not a claim that Spark source is in this batch.

Spark was launched through the existing Java/SBT launcher after a child Windows PowerShell session rejected script execution. No Windows execution policy or security settings were changed. Tests used native Kafka on Java; Docker Compose remains an optional alternative that was not executed here. Stateful analytics, Bloom Filter, MongoDB and visualization remain the team's respective integration work.

OpenAI Codex assisted with integration, debugging, execution and documentation. Zaid remains credited for the original producer and dataset.
