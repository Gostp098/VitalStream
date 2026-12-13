"""Publish three clearly identified, valid synthetic events to vitals.raw."""
from datetime import datetime, timezone
import json
import os
import time

from kafka import KafkaProducer


run_id = os.environ.get("VITALSTREAM_TEST_RUN", datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"))
ts = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
events = [
    ("normal", 80, 98.0),
    ("warning", 115, 98.0),
    ("critical", 140, 98.0),
]
producer = KafkaProducer(
    bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"),
    key_serializer=lambda value: value.encode("utf-8"),
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    acks="all",
)
try:
    for label, heart_rate, spo2 in events:
        event = {
            "event_id": f"VS-FINAL-{run_id}-{label.upper()}",
            "patient_id": f"VS-{run_id}-{label.upper()}",
            "device_id": f"VS-DEVICE-{label.upper()}",
            "ts": ts,
            "heart_rate": heart_rate,
            "spo2": spo2,
            "temperature": 36.8,
            "bp_sys": 120,
            "bp_dia": 75,
            "resp_rate": 16,
            "ward": "cardiologie",
            "battery": 95,
            "scenario": "synthetic_anomaly" if label != "normal" else "normal",
        }
        metadata = producer.send("vitals.raw", key=event["patient_id"], value=event).get(timeout=30)
        print(json.dumps({"label": label, "event_id": event["event_id"], "topic": metadata.topic,
                          "partition": metadata.partition, "offset": metadata.offset, "ts": ts}))
finally:
    producer.flush(timeout=30)
    producer.close(timeout=30)
