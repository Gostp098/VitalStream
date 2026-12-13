"""Crée et aligne les topics Kafka de VitalStream sur config/topics.yaml.

Idempotent : peut être relancé à chaque démarrage (service Compose kafka-init).
- crée les topics absents ;
- augmente le nombre de partitions s'il est inférieur à la configuration
  (Kafka ne permet pas de le réduire : un écart dans ce sens est signalé) ;
- applique retention.ms s'il diffère.
"""
import os
import sys
import time
from pathlib import Path

import yaml
from confluent_kafka.admin import (
    AdminClient,
    AlterConfigOpType,
    ConfigEntry,
    ConfigResource,
    NewPartitions,
    NewTopic,
)

ROOT = Path(__file__).resolve().parents[1]
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPICS_FILE = Path(os.getenv("TOPICS_FILE", ROOT / "config" / "topics.yaml"))
DAY_MS = 24 * 3600 * 1000
WAIT_SECONDS = int(os.getenv("KAFKA_WAIT_SECONDS", "120"))


def wait_for_kafka(admin: AdminClient):
    deadline = time.monotonic() + WAIT_SECONDS
    while True:
        try:
            return admin.list_topics(timeout=10)
        except Exception as exc:  # noqa: BLE001 - toute erreur réseau = broker pas prêt
            if time.monotonic() > deadline:
                sys.exit(f"Kafka injoignable sur {BOOTSTRAP} après {WAIT_SECONDS}s : {exc}")
            print(f"… attente de Kafka ({exc})", flush=True)
            time.sleep(3)


def wait_all(futures, action):
    failed = False
    for key, future in futures.items():
        name = getattr(key, "name", key)
        try:
            future.result()
            print(f"+ {name} : {action}")
        except Exception as exc:  # noqa: BLE001
            failed = True
            print(f"! {name} : {action} impossible : {exc}")
    return failed


def main() -> None:
    wanted = yaml.safe_load(TOPICS_FILE.read_text(encoding="utf-8"))
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    metadata = wait_for_kafka(admin)
    existing = metadata.topics

    to_create, to_grow, failed = [], {}, False
    for t in wanted.values():
        name, partitions = t["name"], int(t["partitions"])
        retention = str(int(t["retention_days"]) * DAY_MS)
        if name not in existing:
            to_create.append(NewTopic(name, num_partitions=partitions, replication_factor=1,
                                      config={"retention.ms": retention}))
            continue
        current = len(existing[name].partitions)
        if current < partitions:
            to_grow[name] = NewPartitions(name, partitions)
        elif current > partitions:
            print(f"! {name} : {current} partitions > {partitions} attendues (réduction impossible)")
        else:
            print(f"= {name} : {current} partitions")

    if to_create:
        failed |= wait_all(admin.create_topics(to_create), "créé")
    if to_grow:
        failed |= wait_all(admin.create_partitions(list(to_grow.values())), "partitions augmentées")

    # Rétention : comparée puis corrigée topic par topic (alter incrémental).
    resources = [ConfigResource(ConfigResource.Type.TOPIC, t["name"]) for t in wanted.values()]
    described = admin.describe_configs(resources)
    for t in wanted.values():
        retention = str(int(t["retention_days"]) * DAY_MS)
        res = next(r for r in described if r.name == t["name"])
        try:
            current = described[res].result()["retention.ms"].value
        except Exception as exc:  # noqa: BLE001
            failed = True
            print(f"! {t['name']} : lecture de la configuration impossible : {exc}")
            continue
        if current != retention:
            update = ConfigResource(ConfigResource.Type.TOPIC, t["name"], incremental_configs=[
                ConfigEntry("retention.ms", retention, incremental_operation=AlterConfigOpType.SET)])
            failed |= wait_all(admin.incremental_alter_configs([update]), f"retention.ms={retention}")

    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
