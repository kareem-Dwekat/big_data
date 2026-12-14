"""Compatibility entry point for older local demo commands; use kafka_producer.py for new runs."""
from kafka_producer import main, send_measurements as replay

__all__ = ['main', 'replay']


if __name__ == '__main__':
    raise SystemExit(main())
