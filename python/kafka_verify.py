"""Run Zaid's producer against an independent consumer and compare the original measurements."""
import argparse
from collections import Counter
import json
import subprocess
import sys
import time
import uuid
from pathlib import Path

from kafka_common import DEFAULT_DATASET, PROJECT_ROOT, load_measurements, write_json
from kafka_producer import nonnegative_rate


def canonical(record):
    return json.dumps(record, ensure_ascii=False, sort_keys=True, allow_nan=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--file', type=Path, default=DEFAULT_DATASET)
    parser.add_argument('--count', type=int, default=20, help='0 verifies the full dataset')
    parser.add_argument('--rate-per-minute', type=nonnegative_rate, default=300)
    parser.add_argument('--timeout-seconds', type=int, default=180)
    parser.add_argument('--run-id', help='Optional unique ID for coordinating an independent Spark test')
    args = parser.parse_args()
    if args.timeout_seconds <= 0:
        parser.error('timeout-seconds must be positive')
    records = load_measurements(args.file, args.count)
    run_id = args.run_id or uuid.uuid4().hex
    directory = PROJECT_ROOT / '.local' / 'verification' / run_id
    directory.mkdir(parents=True)
    ready = directory / 'ready.json'
    receipts = directory / 'received.jsonl'
    consumer_report = directory / 'consumer.json'
    producer_report = directory / 'producer.json'
    consumer_command = [sys.executable, str(Path(__file__).with_name('kafka_consumer_check.py')),
                        '--max-messages', str(len(records)), '--timeout-seconds', str(args.timeout_seconds),
                        '--run-id', run_id, '--ready-file', str(ready), '--output', str(receipts), '--report', str(consumer_report)]
    flags = getattr(subprocess, 'CREATE_NO_WINDOW', 0)
    with (directory / 'consumer.log').open('w', encoding='utf-8') as log:
        consumer = subprocess.Popen(consumer_command, stdout=log, stderr=subprocess.STDOUT, creationflags=flags)
        try:
            deadline = time.monotonic() + min(60, args.timeout_seconds)
            while not ready.exists():
                if consumer.poll() is not None or time.monotonic() > deadline:
                    raise RuntimeError(f'Consumer did not become ready; read {directory / "consumer.log"}')
                time.sleep(0.1)
            command = [sys.executable, str(Path(__file__).with_name('kafka_producer.py')), '--file', str(args.file),
                       '--limit', str(args.count), '--rate-per-minute', str(args.rate_per_minute),
                       '--run-id', run_id, '--report', str(producer_report)]
            producer = subprocess.run(command, check=False)
            if producer.returncode:
                raise RuntimeError(f'Producer failed; read {producer_report}')
            if consumer.wait(timeout=args.timeout_seconds) != 0:
                raise RuntimeError(f'Consumer failed; read {consumer_report}')
        finally:
            if consumer.poll() is None:
                consumer.terminate()
                consumer.wait(timeout=10)
    received = [json.loads(line) for line in receipts.read_text(encoding='utf-8').splitlines()]
    delivered = json.loads(producer_report.read_text(encoding='utf-8'))
    offsets = {(row['topic'], row['partition'], row['offset']) for row in received}
    exact_match = Counter(map(canonical, records)) == Counter(canonical(row['measurement']) for row in received)
    keys_match = all(row['key'] == str(row['measurement']['sensor_id']) for row in received)
    timestamps = [row['broker_timestamp_ms'] for row in received]
    span = (max(timestamps) - min(timestamps)) / 1000.0 if timestamps else 0
    expected_span = (len(records) - 1) * 60.0 / args.rate_per_minute if args.rate_per_minute else 0
    # Kafka timestamps have millisecond resolution; allow modest clock/scheduler variation.
    rate_ok = not args.rate_per_minute or span >= expected_span * 0.9
    result = dict(run_id=run_id, expected=len(records), delivered=delivered['delivered'], received=len(received),
                  unique_offsets=len(offsets), exact_records_and_timestamps=exact_match,
                  keys_match_sensor_id=keys_match, producer_entrypoint='python/kafka_producer.py',
                  rate_per_minute=args.rate_per_minute, broker_timestamp_span_seconds=span,
                  minimum_expected_span_seconds=expected_span, rate_limit_respected=rate_ok,
                  missing_values=sum(row['measurement']['value'] is None for row in received),
                  invalid=sum(bool(row['errors']) for row in received), evidence_directory=str(directory))
    result['ok'] = (exact_match and keys_match and rate_ok and delivered['ok']
                    and result['delivered'] == len(records) == len(received) == len(offsets) and result['invalid'] == 0)
    write_json(directory / 'verification.json', result)
    write_json(PROJECT_ROOT / '.local' / 'verification' / 'latest.json', result)
    print(json.dumps(result))
    return 0 if result['ok'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
