"""Contrôle de santé global de VitalStream, en une commande.

    .venv/Scripts/python scripts/health_check.py            (Windows)
    .venv/bin/python scripts/health_check.py                (Linux/macOS)

Vérifie :
  1. les conteneurs : chaque service du compose est démarré et "healthy"
     (kafka-init : terminé avec le code 0) ;
  2. les points d'accès HTTP : API FastAPI, Angular (nginx) et son proxy /api,
     Elasticsearch, Kibana ;
  3. le flux vivant : débit entrant dans vitals.raw, fraîcheur des agrégats
     dans MongoDB et Elasticsearch, dernière alerte, file DLQ.

Code de sortie 0 si tout est OK, 1 sinon (les avertissements ne font pas échouer).
"""
import json
import subprocess
import sys
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

sys.stdout.reconfigure(encoding="utf-8")
ROOT = Path(__file__).resolve().parents[1]
KAFKA = "localhost:9092"
MONGO = "mongodb://localhost:27018"
ES = "http://localhost:9200"
FRESH_MAX_S = 180          # agrégat le plus récent : fenêtre terminée il y a moins de 3 min
ALERT_WARN_S = 1800        # aucune alerte depuis 30 min : avertissement seulement

results = []               # (niveau, catégorie, message)


def report(level, cat, msg):
    results.append(level)
    icon = {"OK": "✅", "WARN": "⚠️ ", "FAIL": "❌"}[level]
    print(f"{icon} [{cat:<10}] {msg}")


def http(url, timeout=5):
    with urllib.request.urlopen(url, timeout=timeout) as r:
        body = r.read()
        return r.status, body


def age_s(iso):
    ts = datetime.fromisoformat(str(iso).replace("Z", "+00:00"))
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return (datetime.now(timezone.utc) - ts).total_seconds()


def check_containers():
    services = subprocess.run(["docker", "compose", "config", "--services"], cwd=ROOT,
                              capture_output=True, text=True, check=True).stdout.split()
    out = subprocess.run(["docker", "compose", "ps", "-a", "--format", "json"], cwd=ROOT,
                         capture_output=True, text=True, check=True).stdout.strip()
    rows = json.loads(out) if out.startswith("[") else [json.loads(l) for l in out.splitlines() if l]
    by_service = {r["Service"]: r for r in rows}
    for svc in sorted(services):
        r = by_service.get(svc)
        if r is None:
            report("FAIL", "conteneur", f"{svc} : absent (docker compose up -d)")
        elif svc == "kafka-init":
            ok = r["State"] == "exited" and r.get("ExitCode", 1) == 0
            report("OK" if ok else "FAIL", "conteneur", f"{svc} : {r['Status']} (tâche ponctuelle)")
        elif r["State"] == "running" and r.get("Health") in ("healthy", ""):
            report("OK", "conteneur", f"{svc} : {r['Status']}")
        else:
            report("FAIL", "conteneur", f"{svc} : {r['Status']}")


def check_http():
    checks = [
        ("API FastAPI", "http://localhost:8000/health", lambda b: json.loads(b)["status"] == "ok"),
        ("API /docs", "http://localhost:8000/docs", lambda b: b"swagger" in b.lower()),
        ("Angular", "http://localhost:4300/", lambda b: b"<app-root" in b),
        ("Proxy /api", "http://localhost:4300/api/health", lambda b: json.loads(b)["status"] == "ok"),
        ("ES", f"{ES}/_cluster/health", lambda b: json.loads(b)["status"] in ("green", "yellow")),
        ("Kibana", "http://localhost:5601/api/status",
         lambda b: json.loads(b)["status"]["overall"]["level"] == "available"),
    ]
    for name, url, ok in checks:
        try:
            status, body = http(url)
            good = status == 200 and ok(body)
            report("OK" if good else "FAIL", "http", f"{name} : {url} -> {status}")
        except Exception as exc:  # noqa: BLE001
            report("FAIL", "http", f"{name} : {url} -> {exc}")


def check_kafka_flow():
    try:
        from confluent_kafka import Consumer, TopicPartition
    except ImportError:
        report("WARN", "flux", "confluent_kafka absent : débit Kafka non mesuré")
        return
    c = Consumer({"bootstrap.servers": KAFKA, "group.id": "vs-health-check",
                  "enable.auto.commit": False})
    try:
        def total(topic):
            md = c.list_topics(topic, timeout=10).topics[topic]
            return sum(c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1]
                       for p in md.partitions)
        t0, n0 = time.monotonic(), total("vitals.raw")
        time.sleep(5)
        rate = (total("vitals.raw") - n0) / (time.monotonic() - t0)
        report("OK" if rate > 0 else "FAIL", "flux",
               f"vitals.raw : {rate:.1f} événements/s entrants"
               + ("" if rate > 0 else " (simulateur arrêté ?)"))
        dlq = total("vitals.dlq")
        report("OK", "flux", f"vitals.dlq : {dlq} messages rejetés au total")
    except Exception as exc:  # noqa: BLE001
        report("FAIL", "flux", f"Kafka {KAFKA} : {exc}")
    finally:
        c.close()


def check_freshness():
    try:
        from pymongo import MongoClient
        db = MongoClient(MONGO, serverSelectionTimeoutMS=5000).vitalstream
        agg = db.vitals_agg.find_one({"patient_id": {"$regex": "^P-"}}, sort=[("window_end", -1)])
        a = age_s(agg["window_end"]) if agg else None
        ok = a is not None and a < FRESH_MAX_S
        report("OK" if ok else "FAIL", "fraîcheur",
               f"MongoDB vitals_agg : dernière fenêtre {agg and agg['window_end']} "
               f"({'en cours' if a is not None and a < 0 else f'{a:.0f} s' if a is not None else 'aucune'})")
        alert = db.alerts.find_one({"patient_id": {"$regex": "^P-"}}, sort=[("ts", -1)])
        if alert:
            aa = age_s(alert["ts"])
            report("OK" if aa < ALERT_WARN_S else "WARN", "fraîcheur",
                   f"MongoDB alerts : dernière alerte il y a {aa:.0f} s "
                   f"({alert['patient_id']} {alert['metric']} {alert['severity']}, {alert['source']})")
        else:
            report("WARN", "fraîcheur", "MongoDB alerts : aucune alerte")
    except Exception as exc:  # noqa: BLE001
        report("FAIL", "fraîcheur", f"MongoDB {MONGO} : {exc}")

    for index, field in (("vitals-agg-*", "window_end"), ("alerts-*", "ts")):
        try:
            q = json.dumps({"size": 1, "sort": [{field: "desc"}],
                            "query": {"prefix": {"patient_id": "P-"}}}).encode()
            req = urllib.request.Request(f"{ES}/{index}/_search", data=q,
                                         headers={"Content-Type": "application/json"})
            with urllib.request.urlopen(req, timeout=10) as r:
                hits = json.loads(r.read())["hits"]["hits"]
            if not hits:
                report("FAIL", "fraîcheur", f"Elasticsearch {index} : vide")
                continue
            a = age_s(hits[0]["_source"][field])
            limit = FRESH_MAX_S if index.startswith("vitals") else ALERT_WARN_S
            level = "OK" if a < limit else ("FAIL" if index.startswith("vitals") else "WARN")
            report(level, "fraîcheur",
                   f"Elasticsearch {index} : dernier document "
                   f"{'en cours' if a < 0 else f'il y a {a:.0f} s'}")
        except Exception as exc:  # noqa: BLE001
            report("FAIL", "fraîcheur", f"Elasticsearch {index} : {exc}")


def main():
    print(f"VitalStream — contrôle de santé {datetime.now().astimezone():%Y-%m-%d %H:%M:%S}\n")
    check_containers()
    check_http()
    check_kafka_flow()
    check_freshness()
    fails, warns = results.count("FAIL"), results.count("WARN")
    print(f"\n{'TOUT VA BIEN' if not fails else 'PROBLÈME DÉTECTÉ'} : "
          f"{results.count('OK')} OK, {warns} avertissement(s), {fails} échec(s)")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
