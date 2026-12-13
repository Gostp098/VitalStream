"""Crée les topics Kafka de VitalStream à partir de config/topics.yaml."""
import os
import sys
from pathlib import Path

import yaml
from confluent_kafka.admin import AdminClient, NewTopic

ROOT = Path(__file__).resolve().parents[1]
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
DAY_MS = 24 * 3600 * 1000


def main() -> None:
    topics = yaml.safe_load((ROOT / "config" / "topics.yaml").read_text(encoding="utf-8"))
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})

    try:
        existing = set(admin.list_topics(timeout=10).topics)
    except Exception as exc:
        sys.exit(f"Kafka injoignable sur {BOOTSTRAP} : {exc}")

    to_create = []
    for t in topics.values():
        if t["name"] in existing:
            print(f"= {t['name']} existe déjà")
            continue
        to_create.append(
            NewTopic(
                t["name"],
                num_partitions=t["partitions"],
                replication_factor=1,  # un seul broker KRaft
                config={"retention.ms": str(t["retention_days"] * DAY_MS)},
            )
        )

    if not to_create:
        return
    for name, future in admin.create_topics(to_create).items():
        try:
            future.result()
            print(f"+ {name} créé")
        except Exception as exc:
            print(f"! {name} : {exc}")


if __name__ == "__main__":
    main()