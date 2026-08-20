import argparse
import csv
import json
import sys
import time
from pathlib import Path

try:
    from kafka import KafkaProducer
except ImportError:
    print('Install dependency first: pip install kafka-python', file=sys.stderr)
    raise


def main():
    parser = argparse.ArgumentParser(description='Stream subscription CSV rows into Kafka as JSON messages.')
    parser.add_argument('--input', required=True)
    parser.add_argument('--topic', default='subscription_transactions')
    parser.add_argument('--bootstrap-server', default='localhost:9092')
    parser.add_argument('--max-rows', type=int, default=0, help='0 means all rows')
    parser.add_argument('--sleep-ms', type=int, default=0)
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_server,
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode('utf-8'),
        acks='all',
        retries=5,
        linger_ms=20,
    )

    count = 0
    path = Path(args.input)
    with path.open('r', encoding='utf-8-sig', newline='') as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            producer.send(args.topic, value=row)
            count += 1
            if count % 10000 == 0:
                producer.flush()
                print(f'Sent {count:,} rows', flush=True)
            if args.sleep_ms:
                time.sleep(args.sleep_ms / 1000)
            if args.max_rows and count >= args.max_rows:
                break

    producer.flush()
    producer.close()
    print(f'Finished. Total rows sent: {count:,}')


if __name__ == '__main__':
    main()
