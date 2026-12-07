"""Bounded diagnostic Kafka consumer; independent of Spark's consumer and offsets."""
import argparse
import json
import time
import uuid
from pathlib import Path
from typing import TextIO

from kafka import KafkaConsumer

from kafka_common import BOOTSTRAP_SERVERS, RUN_HEADER, TOPIC, measurement_errors, write_json


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--bootstrap-servers', default=BOOTSTRAP_SERVERS)
    parser.add_argument('--topic', default=TOPIC)
    parser.add_argument('--group-id', default=f'airsense-check-{uuid.uuid4().hex}')
    parser.add_argument('--max-messages', type=int, default=20, help='0 listens until timeout or Ctrl+C')
    parser.add_argument('--timeout-seconds', type=float, default=60)
    parser.add_argument('--from-beginning', action='store_true')
    parser.add_argument('--run-id')
    parser.add_argument('--ready-file', type=Path)
    parser.add_argument('--output', type=Path, help='JSONL receipts including Kafka offsets')
    parser.add_argument('--report', type=Path)
    args = parser.parse_args()
    if args.max_messages < 0 or args.timeout_seconds <= 0:
        parser.error('max-messages must be nonnegative and timeout-seconds must be positive')
    summary = dict(received=0, valid=0, invalid=0, ignored=0, missing_values=0, group_id=args.group_id, run_id=args.run_id)
    consumer = None
    output: TextIO | None = None
    interrupted = False
    error = None
    deadline = time.monotonic() + args.timeout_seconds
    try:
        consumer = KafkaConsumer(
            bootstrap_servers=args.bootstrap_servers.split(','), group_id=args.group_id,
            client_id='airsense-diagnostic-consumer', enable_auto_commit=False,
            auto_offset_reset='earliest' if args.from_beginning else 'latest',
            request_timeout_ms=40000,
            max_poll_records=100,
        )
        consumer.subscribe([args.topic])
        while not consumer.assignment():
            consumer.poll(timeout_ms=200, max_records=1)
            if time.monotonic() >= deadline:
                raise TimeoutError('No partition assignment received from Kafka.')
        # Establish offsets before signaling readiness to the replay process.
        if args.from_beginning:
            consumer.seek_to_beginning(*consumer.assignment())
        else:
            consumer.seek_to_end(*consumer.assignment())
        offsets = {f'{p.topic}:{p.partition}': consumer.position(p) for p in consumer.assignment()}
        if args.ready_file:
            write_json(args.ready_file, {'group_id': args.group_id, 'starting_offsets': offsets})
        print(json.dumps({'ready': True, 'starting_offsets': offsets}), flush=True)
        if args.output:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            output = args.output.open('w', encoding='utf-8')
        while time.monotonic() < deadline and (not args.max_messages or summary['received'] < args.max_messages):
            batches = consumer.poll(timeout_ms=200)
            for messages in batches.values():
                for message in messages:
                    headers = dict(message.headers)
                    if args.run_id and headers.get(RUN_HEADER) != args.run_id.encode('utf-8'):
                        summary['ignored'] += 1
                        continue
                    try:
                        record = json.loads(message.value.decode('utf-8'))
                        errors = measurement_errors(record)
                    except (ValueError, UnicodeError, AttributeError) as invalid:
                        record, errors = None, [str(invalid)]
                    try:
                        key = message.key.decode('utf-8') if message.key is not None else None
                    except UnicodeError:
                        key = None
                        errors.append('Kafka key must be UTF-8')
                    if isinstance(record, dict) and 'sensor_id' in record and key != str(record['sensor_id']):
                        errors.append('Kafka key must equal sensor_id')
                    receipt = dict(topic=message.topic, partition=message.partition, offset=message.offset,
                                   key=key, broker_timestamp_ms=message.timestamp, measurement=record, errors=errors)
                    summary['received'] += 1
                    summary['invalid' if errors else 'valid'] += 1
                    if isinstance(record, dict) and record.get('value') is None:
                        summary['missing_values'] += 1
                    print(json.dumps(receipt, ensure_ascii=True), flush=True)
                    if output is not None:
                        output.write(json.dumps(receipt, ensure_ascii=False) + '\n')
                        output.flush()
                    if args.max_messages and summary['received'] >= args.max_messages:
                        break
                if args.max_messages and summary['received'] >= args.max_messages:
                    break
    except KeyboardInterrupt:
        interrupted = True
    except Exception as failure:
        error = f'{type(failure).__name__}: {failure}'
    finally:
        if output is not None:
            output.close()
        if consumer is not None:
            consumer.close()
        summary['interrupted'] = interrupted
        summary['ok'] = not error and not summary['invalid'] and (not args.max_messages or summary['received'] == args.max_messages)
        if error:
            summary['error'] = error
        if args.report:
            write_json(args.report, summary)
        print(json.dumps(summary), flush=True)
    return 130 if interrupted else (0 if summary['ok'] else 1)


if __name__ == '__main__':
    raise SystemExit(main())
