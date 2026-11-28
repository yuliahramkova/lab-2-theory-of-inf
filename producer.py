import json
import os
import time
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer

BOOTSTRAP = "host.docker.internal:9092"
TOPIC = os.environ.get("TOPIC", "iot-events")
PAUSE = float(os.environ.get("PAUSE_SECONDS", "12"))

base_raw = os.environ.get("BASE_TIME")
if base_raw:
    base = datetime.fromisoformat(base_raw.replace("Z", "+00:00"))
else:
    base = datetime.now(timezone.utc).replace(microsecond=0)
print("BASE_TIME=" + base.isoformat().replace("+00:00", "Z"), flush=True)


def serialize(value):
    if isinstance(value, bytes):
        return value
    return json.dumps(value).encode("utf-8")


producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    acks="all",
    retries=10,
    value_serializer=serialize,
)


def report(label, metadata):
    print(f"sent {label} partition={metadata.partition} offset={metadata.offset}", flush=True)


def send_event(event_id, event_time, device_id, value):
    event = {
        "event_id": event_id,
        "event_time": event_time.isoformat().replace("+00:00", "Z"),
        "device_id": device_id,
        "event_type": "temperature",
        "value": value,
    }
    metadata = producer.send(TOPIC, value=event).get(timeout=15)
    report(f"event_id={event_id} event_time={event['event_time']}", metadata)


def send_raw(label, payload):
    metadata = producer.send(TOPIC, value=payload).get(timeout=15)
    report(label, metadata)


# Шаг 1: продвигаем watermark.
send_event("evt-current-001", base, "sensor-01", 22.1)
time.sleep(PAUSE)

# Шаги 2-4 (один micro-batch): дубль, позднее внутри watermark, позднее за watermark.
send_event("evt-current-001", base, "sensor-01", 22.1)
send_event("evt-late-002", base - timedelta(minutes=5), "sensor-02", 19.9)
send_event("evt-late-001", base - timedelta(minutes=16), "sensor-01", 21.4)
time.sleep(PAUSE)

# Шаги 5-7: дубль позднего, битое сообщение, обычное событие.
send_event("evt-late-001", base - timedelta(minutes=16), "sensor-01", 21.4)
send_raw("BROKEN_JSON(no event_time)", b'{"event_id": "evt-bad-001", "device_id": "sensor-01"')
send_event("evt-current-002", base + timedelta(seconds=1), "sensor-02", 18.7)

producer.flush()
producer.close()
print("producer finished", flush=True)