import copy
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from kafka_common import json_bytes, load_measurements, measurement_errors
from kafka_producer import create_producer, send_data, send_measurements


class KafkaIngestionTests(unittest.TestCase):
    def setUp(self):
        self.record = dict(location_id=17, location='Delhi', sensor_id=12234787,
                           parameter='pm25', value=123.0, unit='\u00b5g/m\u00b3',
                           timestamp='2025-02-18T20:00:00Z')

    def test_utf8_serialization_preserves_original_schema_and_timestamp(self):
        before = copy.deepcopy(self.record)
        self.assertEqual(json.loads(json_bytes(self.record)), before)
        self.assertIn('\u00b5g/m\u00b3'.encode(), json_bytes(self.record))
        self.assertEqual(self.record, before)

    def test_sensor_metadata_is_not_accepted_as_a_measurement(self):
        del self.record['value']
        del self.record['timestamp']
        self.assertEqual(measurement_errors(self.record), ['missing value', 'missing timestamp'])

    def test_nonfinite_numbers_and_boolean_ids_are_rejected(self):
        self.record.update(sensor_id=True, value=float('nan'))
        self.assertEqual(len(measurement_errors(self.record)), 2)

    def test_timestamp_requires_explicit_timezone_without_rewriting_it(self):
        self.record['timestamp'] = '2025-02-18T22:00:00+02:00'
        self.assertEqual(measurement_errors(self.record), [])
        self.assertEqual(self.record['timestamp'], '2025-02-18T22:00:00+02:00')
        self.record['timestamp'] = '2025-02-18T22:00:00'
        self.assertIn('timestamp must contain a timezone', measurement_errors(self.record))

    def test_negative_values_are_preserved_for_teammates_cleaning(self):
        self.record['value'] = -1.0
        self.assertEqual(measurement_errors(self.record), [])

    def test_null_measurement_values_are_preserved_and_counted(self):
        self.record['value'] = None
        self.assertEqual(measurement_errors(self.record), [])
        producer = Mock()
        result = send_measurements([self.record], rate_per_minute=0, producer_factory=lambda **kwargs: producer)
        self.assertTrue(result['ok'])
        self.assertEqual(result['missing_values'], 1)
        self.assertIsNone(producer.send.call_args.kwargs['value']['value'])

    def test_entire_selected_range_is_validated_before_replay(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'input.json'
            path.write_text(json.dumps([self.record, {'sensor_id': 2}]), encoding='utf-8')
            self.assertEqual(len(load_measurements(path, limit=1)), 1)
            with self.assertRaisesRegex(ValueError, 'record 1'):
                load_measurements(path)

    def test_delivery_failure_is_counted_and_remaining_records_are_not_lost_silently(self):
        producer = Mock()
        success, failure = Mock(), Mock()
        failure.get.side_effect = RuntimeError('broker unavailable')
        producer.send.side_effect = [success, failure]
        result = send_measurements([self.record] * 3, rate_per_minute=0, producer_factory=lambda **kwargs: producer)
        self.assertEqual((result['delivered'], result['failed'], result['not_sent']), (1, 1, 1))
        self.assertFalse(result['ok'])
        producer.close.assert_called_once()

    def test_connection_failure_reports_every_record_as_unsent(self):
        def unavailable(**kwargs):
            raise RuntimeError('no brokers')
        result = send_measurements([self.record] * 2, rate_per_minute=0, producer_factory=unavailable)
        self.assertEqual(result['delivered'], 0)
        self.assertEqual(result['not_sent'], 2)
        self.assertFalse(result['ok'])

    def test_wire_serializers_preserve_sensor_key_utf8_and_original_record(self):
        factory = Mock()
        create_producer(producer_factory=factory)
        options = factory.call_args.kwargs
        self.assertEqual(options['key_serializer'](self.record['sensor_id']), b'12234787')
        self.assertEqual(json.loads(options['value_serializer'](self.record)), self.record)
        self.assertIn('\u00b5g/m\u00b3'.encode(), options['value_serializer'](self.record))

    def test_pacing_starts_after_connection_and_does_not_catch_up_after_slow_delivery(self):
        now = [0.0]
        send_times = []
        producer = Mock()

        def connect(**kwargs):
            now[0] += 5.0
            return producer

        def send(*args, **kwargs):
            send_times.append(now[0])
            receipt = Mock()
            if len(send_times) == 1:
                receipt.get.side_effect = lambda **options: now.__setitem__(0, now[0] + 2.0)
            return receipt

        producer.send.side_effect = send
        with patch('kafka_producer.time.monotonic', side_effect=lambda: now[0]), \
                patch('kafka_producer.time.sleep', side_effect=lambda seconds: now.__setitem__(0, now[0] + seconds)):
            result = send_measurements([self.record] * 3, rate_per_minute=120, producer_factory=connect)
        self.assertTrue(result['ok'])
        self.assertEqual(send_times, [5.0, 7.0, 7.5])

    def test_invalid_rates_are_rejected_before_connecting(self):
        for rate in (-1, float('nan'), float('inf')):
            with self.subTest(rate=rate):
                factory = Mock()
                with self.assertRaises(ValueError):
                    send_measurements([self.record], rate_per_minute=rate, producer_factory=factory)
                factory.assert_not_called()

    def test_metadata_wait_does_not_shorten_the_first_message_interval(self):
        now = [0.0]
        queued_at = []
        producer = Mock()

        def send(*args, **kwargs):
            if not queued_at:
                now[0] += 0.15
            queued_at.append(now[0])
            return Mock()

        producer.send.side_effect = send
        with patch('kafka_producer.time.monotonic', side_effect=lambda: now[0]), \
                patch('kafka_producer.time.sleep', side_effect=lambda seconds: now.__setitem__(0, now[0] + seconds)):
            result = send_measurements([self.record] * 3, rate_per_minute=120,
                                       producer_factory=lambda **kwargs: producer)
        self.assertTrue(result['ok'])
        self.assertEqual(queued_at, [0.15, 0.65, 1.15])

    def test_invalid_dataset_is_rejected_before_connecting(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'input.json'
            path.write_text(json.dumps([self.record, {'sensor_id': 2}]), encoding='utf-8')
            factory = Mock()
            with self.assertRaisesRegex(ValueError, 'record 1'):
                send_data(path, producer_factory=factory)
            factory.assert_not_called()

    def test_interruption_accounts_for_the_unconfirmed_message_and_closes_the_producer(self):
        producer = Mock()
        producer.send.return_value.get.side_effect = KeyboardInterrupt
        result = send_measurements([self.record] * 3, rate_per_minute=0, producer_factory=lambda **kwargs: producer)
        self.assertEqual((result['delivered'], result['failed'], result['not_sent']), (0, 1, 2))
        self.assertTrue(result['interrupted'])
        self.assertFalse(result['ok'])
        producer.close.assert_called_once()


if __name__ == '__main__':
    unittest.main()
