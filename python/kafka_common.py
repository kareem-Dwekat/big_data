"""Shared Kafka settings and measurement checks; no OpenAQ collection or API calls."""
import json
import math
import os
from datetime import datetime
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(PROJECT_ROOT / '.env', override=False)
BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', '127.0.0.1:9092')
TOPIC = os.getenv('AIRSENSE_KAFKA_TOPIC', 'air_quality_raw')  # Legacy schema stays separate from WeatherSense.
DEFAULT_DATASET = PROJECT_ROOT / 'python' / 'air_quality_measurements.json'
REQUIRED_FIELDS = ('location_id', 'location', 'sensor_id', 'parameter', 'value', 'unit', 'timestamp')
RUN_HEADER = 'airsense-run-id'


def measurement_errors(record):
    """Validate transport fields without cleaning, deduplicating, or changing values."""
    if not isinstance(record, dict):
        return ['measurement must be a JSON object']
    errors = [f'missing {field}' for field in REQUIRED_FIELDS if field not in record]
    if errors:
        return errors
    for field in ('location_id', 'sensor_id'):
        if type(record[field]) is not int or record[field] <= 0:
            errors.append(f'{field} must be a positive integer')
    for field in ('location', 'parameter', 'unit', 'timestamp'):
        if not isinstance(record[field], str) or not record[field].strip():
            errors.append(f'{field} must be a nonempty string')
    value = record['value']
    if value is not None and (isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value)):
        errors.append('value must be a finite number or null')
    # OpenAQ's saved dataset includes null values; preserve them for downstream cleaning.
    # Negative sensor readings are transported unchanged for downstream cleaning.
    if isinstance(record['timestamp'], str):
        try:
            parsed = datetime.fromisoformat(record['timestamp'].replace('Z', '+00:00'))
            if parsed.tzinfo is None:
                errors.append('timestamp must contain a timezone')
        except ValueError:
            errors.append('timestamp must be ISO 8601')
    return errors


def load_measurements(path, limit=0, start_index=0):
    with Path(path).open(encoding='utf-8-sig') as stream:
        records = json.load(stream)
    if not isinstance(records, list):
        raise ValueError('The dataset must be a JSON array of measurements, not sensor metadata.')
    if limit < 0 or start_index < 0:
        raise ValueError('limit and start-index must be nonnegative')
    selected = records[start_index:start_index + limit if limit else None]
    if not selected:
        raise ValueError('The selected dataset range is empty.')
    # Check the entire selected range before sending any of it.
    for index, record in enumerate(selected, start=start_index):
        errors = measurement_errors(record)
        if errors:
            raise ValueError(f'Invalid dataset record {index}: {"; ".join(errors)}')
    return selected


def json_bytes(record):
    return json.dumps(record, ensure_ascii=False, allow_nan=False, separators=(',', ':')).encode('utf-8')


def write_json(path, content):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(content, ensure_ascii=False, indent=2), encoding='utf-8')
