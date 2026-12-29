import json
from datetime import datetime, timezone

from kafka import KafkaConsumer, KafkaProducer

SERVER = "127.0.0.1:29092"


def now():
    return datetime.now(timezone.utc).isoformat()


def writer():
    return KafkaProducer(bootstrap_servers=SERVER, acks="all", max_in_flight_requests_per_connection=1,
                         value_serializer=lambda row: json.dumps(row, ensure_ascii=False).encode())


def reader(topic, group):
    return KafkaConsumer(topic, bootstrap_servers=SERVER, group_id=group,
                         enable_auto_commit=False, auto_offset_reset="earliest",
                         value_deserializer=json.loads, max_poll_records=1)


def messages(client):
    while True:
        for records in client.poll(timeout_ms=1000, max_records=1).values():
            yield from records
