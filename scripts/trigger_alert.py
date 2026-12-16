"""Déclenche une alerte CRITICAL de démonstration et suit sa propagation.

    .venv/Scripts/python scripts/trigger_alert.py                       # FC 150 bpm, nouveau patient DEMO-…
    .venv/Scripts/python scripts/trigger_alert.py --metric spo2 --value 85
    .venv/Scripts/python scripts/trigger_alert.py --patient P-0003 --ward urgences

Publie UN événement hors seuil dans vitals.raw (scenario « synthetic_anomaly »), puis
attend l'alerte dans MongoDB et Elasticsearch et affiche les délais. Le dashboard
Kibana 01 se rafraîchit toutes les 10 s.

Par défaut, chaque exécution crée un patient « DEMO-hhmmss » : l'anti-rafale de Spark
masque 5 minutes une 2e alerte CRITICAL de même source sur le même patient et la même
mesure. Avec --patient, attendre 5 minutes entre deux déclenchements.
"""
import argparse
import json
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone

import requests
from confluent_kafka import Producer
from pymongo import MongoClient

sys.stdout.reconfigure(encoding="utf-8")

NORMAL = {"heart_rate": 78, "spo2": 97.5, "temperature": 36.8, "bp_sys": 120, "bp_dia": 78,
          "resp_rate": 16}
DEFAULT_VALUE = {"heart_rate": 150, "spo2": 85.0, "temperature": 40.2, "bp_sys": 190,
                 "resp_rate": 34}
WARDS = ["cardiologie", "reanimation", "urgences", "pediatrie", "medecine_generale"]
COOLDOWN_S = 300


def iso(dt):
    return dt.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--patient", help="identifiant patient (défaut : DEMO-hhmmss, nouveau à chaque fois)")
    ap.add_argument("--ward", default="urgences", choices=WARDS,
                    help="service du patient (défaut : urgences, visible par le compte infirmier)")
    ap.add_argument("--metric", default="heart_rate", choices=sorted(DEFAULT_VALUE))
    ap.add_argument("--value", type=float, help="valeur hors seuil (défaut selon la mesure, FC = 150)")
    ap.add_argument("--kafka", default="localhost:9092")
    ap.add_argument("--mongo", default="mongodb://localhost:27018")
    ap.add_argument("--es", default="http://localhost:9200")
    ap.add_argument("--timeout", type=float, default=60)
    args = ap.parse_args()

    now = datetime.now(timezone.utc)
    patient = args.patient or f"DEMO-{now.astimezone():%H%M%S}"
    value = args.value if args.value is not None else DEFAULT_VALUE[args.metric]
    db = MongoClient(args.mongo, serverSelectionTimeoutMS=5000).vitalstream

    recent = db.alerts.find_one({"patient_id": patient, "metric": args.metric, "source": "rule",
                                 "severity": "CRITICAL",
                                 "ts": {"$gte": iso(now - timedelta(seconds=COOLDOWN_S))}})
    if recent:
        print(f"⚠️  {patient} a déjà une alerte CRITICAL {args.metric} à {recent['ts']} : "
              f"l'anti-rafale masquera celle-ci pendant 5 min. Omettre --patient pour un nouveau patient.")

    event = {"event_id": f"{patient}-{uuid.uuid4()}", "patient_id": patient,
             "device_id": f"D-{patient}", "ts": iso(now), **NORMAL, args.metric: value,
             "ward": args.ward, "battery": 90, "scenario": "synthetic_anomaly"}
    if args.metric == "heart_rate":
        event["heart_rate"] = int(value)

    producer = Producer({"bootstrap.servers": args.kafka, "acks": "all"})
    t0 = time.time()
    producer.produce("vitals.raw", key=patient, value=json.dumps(event))
    if producer.flush(10):
        sys.exit("❌ Kafka n'a pas confirmé l'envoi")
    print(f"📤 {iso(now)} publié dans vitals.raw : {patient} ({args.ward}) {args.metric} = {value}")

    query = {"patient_id": patient, "metric": args.metric, "source": "rule", "severity": "CRITICAL"}
    es_query = {"size": 1, "query": {"bool": {"filter": [
        {"term": {"patient_id.keyword": patient}}, {"term": {"metric.keyword": args.metric}},
        {"term": {"source.keyword": "rule"}}, {"term": {"severity.keyword": "CRITICAL"}}]}}}
    seen = {}
    while time.time() - t0 < args.timeout and len(seen) < 2:
        if "MongoDB" not in seen and db.alerts.find_one({**query, "ts": {"$gte": iso(now - timedelta(seconds=1))}}):
            seen["MongoDB"] = time.time() - t0
            print(f"✅ MongoDB        alerte CRITICAL après {seen['MongoDB']:.1f} s")
        if "Elasticsearch" not in seen:
            r = requests.post(f"{args.es}/alerts-*/_search", json=es_query, timeout=10)
            if r.ok and r.json()["hits"]["hits"]:
                seen["Elasticsearch"] = time.time() - t0
                print(f"✅ Elasticsearch  alerte CRITICAL après {seen['Elasticsearch']:.1f} s")
        time.sleep(0.5)

    for target in ("MongoDB", "Elasticsearch"):
        if target not in seen:
            print(f"❌ {target} : pas d'alerte après {args.timeout:.0f} s")
    print("\nÀ voir maintenant :")
    print("  Kibana  http://localhost:5601/app/dashboards#/view/57cd83eb-a0c0-47b0-ba83-e3054b3a3446"
          "  (rafraîchi toutes les 10 s)")
    print(f"  Angular http://localhost:4300/alerts  (recharger la page, chercher {patient})")
    sys.exit(0 if len(seen) == 2 else 1)


if __name__ == "__main__":
    main()
