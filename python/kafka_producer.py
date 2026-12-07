"""Zaid's saved-measurement producer, extended with rate control and Kafka diagnostics."""
import argparse
import json
import math
import os
import sys
import time
from pathlib import Path

from kafka import KafkaProducer

from kafka_common import (
    BOOTSTRAP_SERVERS, DEFAULT_DATASET, PROJECT_ROOT, RUN_HEADER, TOPIC,
    json_bytes, load_measurements, write_json,
)


def create_producer(bootstrap_servers=BOOTSTRAP_SERVERS, producer_factory=KafkaProducer):
    return producer_factory(
        bootstrap_servers=bootstrap_servers.split(','), client_id='airsense-measurement-producer',
        value_serializer=json_bytes, key_serializer=lambda sensor_id: str(sensor_id).encode('utf-8'),
        acks='all', enable_idempotence=True, retries=10,
        max_in_flight_requests_per_connection=5, compression_type='gzip',
        request_timeout_ms=20000, delivery_timeout_ms=60000, max_block_ms=10000,
    )


def send_measurements(records, bootstrap_servers=BOOTSTRAP_SERVERS, topic=TOPIC, rate_per_minute=300,
                      run_id=None, start_index=0, report_path=None, producer_factory=KafkaProducer):
    if not math.isfinite(rate_per_minute) or rate_per_minute < 0:
        raise ValueError('rate-per-minute must be finite and nonnegative; 0 means unthrottled.')
    summary = dict(selected=len(records), attempted=0, delivered=0, failed=0,
                   not_sent=len(records), interrupted=False, topic=topic, run_id=run_id,
                   rate_per_minute=rate_per_minute,
                   missing_values=sum(row['value'] is None for row in records))
    producer = None
    failure = None
    started = time.monotonic()
    try:
        producer = create_producer(bootstrap_servers, producer_factory)
        # Start pacing after connecting. Slow connections or acknowledgments must not cause a catch-up burst.
        next_send_at = time.monotonic()
        for index, record in enumerate(records):
            if rate_per_minute:
                delay = next_send_at - time.monotonic()
                if delay > 0:
                    time.sleep(delay)
            summary['attempted'] += 1
            summary['not_sent'] -= 1
            try:
                headers = [(RUN_HEADER, run_id.encode('utf-8'))] if run_id else []
                future = producer.send(topic, key=record['sensor_id'], value=record, headers=headers)
                if rate_per_minute:
                    # send() may first fetch metadata; pace from when this message was actually queued.
                    next_send_at = time.monotonic() + 60.0 / rate_per_minute
                future.get(timeout=65)
                summary['delivered'] += 1
            except Exception as error:
                summary['failed'] += 1
                failure = error
                summary['failed_source_index'] = start_index + index
                summary['error'] = f'{type(error).__name__}: {error}'
                break
        producer.flush(timeout=65)
    except KeyboardInterrupt:
        summary['interrupted'] = True
        if summary['attempted'] > summary['delivered'] + summary['failed']:
            summary['failed'] += 1
    except Exception as error:
        failure = error
        summary['error'] = f'{type(error).__name__}: {error}'
    finally:
        if producer is not None:
            try:
                producer.close(timeout=10)
            except Exception as error:
                failure = failure or error
                summary.setdefault('error', f'{type(error).__name__}: {error}')
        summary['elapsed_seconds'] = round(time.monotonic() - started, 3)
        summary['ok'] = not failure and not summary['interrupted'] and summary['delivered'] == summary['selected']
        if report_path:
            write_json(report_path, summary)
    return summary


def send_data(file_path=DEFAULT_DATASET, limit=0, start_index=0, **settings):
    # Validate the entire selected range before opening a Kafka connection.
    records = load_measurements(file_path, limit, start_index)
    return send_measurements(records, start_index=start_index, **settings)


def nonnegative_rate(value):
    rate = float(value)
    if not math.isfinite(rate) or rate < 0:
        raise argparse.ArgumentTypeError('rate must be finite and nonnegative; 0 means unthrottled')
    return rate


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--file', type=Path, default=DEFAULT_DATASET)
    parser.add_argument('--bootstrap-servers', default=BOOTSTRAP_SERVERS)
    parser.add_argument('--topic', default=TOPIC)
    parser.add_argument('--limit', type=int, default=0, help='0 sends the full dataset')
    parser.add_argument('--start-index', type=int, default=0)
    parser.add_argument('--rate-per-minute', type=nonnegative_rate,
                        default=os.getenv('INGESTION_RATE_PER_MINUTE', '300'))
    parser.add_argument('--run-id', help='Optional diagnostic header; measurement JSON remains unchanged')
    parser.add_argument('--report', type=Path, default=PROJECT_ROOT / '.local' / 'producer-summary.json')
    parser.add_argument('--dry-run', action='store_true')
    args = parser.parse_args()
    try:
        if args.dry_run:
            records = load_measurements(args.file, args.limit, args.start_index)
            print(json.dumps({'validated': len(records), 'file': str(args.file), 'timestamps': 'unchanged'}))
            return 0
        result = send_data(args.file, args.limit, args.start_index,
                           bootstrap_servers=args.bootstrap_servers, topic=args.topic,
                           rate_per_minute=args.rate_per_minute, run_id=args.run_id, report_path=args.report)
        print(json.dumps(result))
        return 0 if result['ok'] else (130 if result['interrupted'] else 1)
    except Exception as error:
        print(f'Producer failed before delivery: {error}', file=sys.stderr)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
