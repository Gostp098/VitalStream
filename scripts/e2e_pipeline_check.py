"""Contrôle de bout en bout de la pipeline VitalStream sur la stack Docker en marche.

Publie des événements ciblés pour un patient de test isolé (identifiant E2E-<run>),
puis vérifie chaque besoin fonctionnel et mesure le délai observé à chaque étape :

  vitals.raw -> Spark (alerts.raw, vitals.dlq, vitals.agg) -> MongoDB -> topic alerts
  -> Logstash -> Elasticsearch -> Kibana (proxy console) -> API FastAPI

Les données de test restent dans les puits (elles portent le préfixe E2E-).
Usage :
  .venv/Scripts/python -I scripts/e2e_pipeline_check.py --out benchmarks/results/e2e.json
Variables : KAFKA_BOOTSTRAP, MONGO_URI, ES_URL, KIBANA_URL, API_URL,
            VITALSTREAM_ADMIN_EMAIL / VITALSTREAM_ADMIN_PASSWORD (ou .env).
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import random
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import requests
from confluent_kafka import Consumer, Producer, TopicPartition
from pymongo import MongoClient

ROOT = Path(__file__).resolve().parents[1]
BOOT = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
MONGO = os.getenv("MONGO_URI", "mongodb://localhost:27018")
ES = os.getenv("ES_URL", "http://localhost:9200")
KIBANA = os.getenv("KIBANA_URL", "http://localhost:5601")
API = os.getenv("API_URL", "http://localhost:8000")
WARD = "cardiologie"


def load_env() -> dict[str, str]:
    env = {}
    path = ROOT / ".env"
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip()
    env.update({k: v for k, v in os.environ.items() if k.startswith("VITALSTREAM_")})
    return env


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def now() -> datetime:
    return datetime.now(timezone.utc)


class TopicWatcher:
    """Lit un topic depuis sa fin actuelle et garde les messages qui contiennent `marker`."""

    def __init__(self, topic: str, marker: str):
        self.topic, self.marker = topic, marker
        self.messages: list[tuple[float, dict | str]] = []
        self.consumer = Consumer({"bootstrap.servers": BOOT, "group.id": f"e2e-{uuid.uuid4()}",
                                  "enable.auto.commit": False})
        md = self.consumer.list_topics(topic, timeout=10).topics[topic]
        parts = []
        for p in md.partitions:
            _, high = self.consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            parts.append(TopicPartition(topic, p, high))
        self.consumer.assign(parts)
        self.stop = False
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()

    def run(self):
        while not self.stop:
            msg = self.consumer.poll(0.1)
            if msg is None or msg.error():
                continue
            raw = msg.value().decode("utf-8", "replace")
            if self.marker in raw:
                try:
                    value = json.loads(raw)
                except ValueError:
                    value = raw
                self.messages.append((time.time(), value))

    def close(self):
        self.stop = True
        self.thread.join(timeout=3)
        self.consumer.close()


def wait_for(predicate, timeout: float, interval: float = 0.2):
    deadline = time.time() + timeout
    while time.time() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(interval)
    return None


def main() -> int:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=None)
    ap.add_argument("--timeout", type=float, default=90)
    args = ap.parse_args()

    env = load_env()
    run = now().strftime("%Y%m%dT%H%M%S")
    patient = f"E2E-{run}"
    results: dict = {"run": run, "patient_id": patient, "checks": {}, "delays_s": {}}
    checks = results["checks"]

    def check(name: str, ok: bool, evidence):
        checks[name] = {"ok": bool(ok), "evidence": evidence}
        print(f"[{'OK ' if ok else 'KO '}] {name} : {json.dumps(evidence, ensure_ascii=False, default=str)[:300]}", flush=True)

    mongo = MongoClient(MONGO, serverSelectionTimeoutMS=5000)["vitalstream"]
    http = requests.Session()
    login = http.post(f"{API}/auth/login", json={"email": env["VITALSTREAM_ADMIN_EMAIL"],
                                                 "password": env["VITALSTREAM_ADMIN_PASSWORD"]}, timeout=10)
    login.raise_for_status()

    watchers = {t: TopicWatcher(t, patient) for t in ("vitals.raw", "alerts.raw", "alerts", "vitals.agg", "vitals.dlq")}
    producer = Producer({"bootstrap.servers": BOOT, "acks": "all", "linger.ms": 0})
    rng = random.Random(7)

    def event(hr: float, ts: datetime, *, event_id: str | None = None, **over) -> dict:
        e = {"event_id": event_id or f"{patient}-{uuid.uuid4()}", "patient_id": patient,
             "device_id": f"D-{patient}", "ts": iso(ts), "heart_rate": int(hr), "spo2": 97.5,
             "temperature": 36.8, "bp_sys": 120, "bp_dia": 78, "resp_rate": 16, "ward": WARD,
             "battery": 90, "scenario": "normal"}
        e.update(over)
        return e

    def send(value, key: str | None = patient):
        payload = value if isinstance(value, (bytes, str)) else json.dumps(value)
        producer.produce("vitals.raw", key=key, value=payload)
        producer.flush(10)

    try:
        # 1. Événements invalides -> DLQ, un par motif de rejet.
        t = now()
        invalid = {
            "invalid_json_or_event": '{"patient_id": "%s", "broken": ' % patient,
            "missing_or_invalid_required_field": {k: v for k, v in event(80, t).items() if k != "spo2"},
            "invalid_timestamp": {**event(80, t), "ts": "pas-une-date"},
            "measurement_out_of_range": event(80, t, spo2=120.0),
            "invalid_blood_pressure_order": event(80, t, bp_sys=80, bp_dia=95),
            "invalid_scenario": event(80, t, scenario="piratage"),
        }
        t_dlq = time.time()
        for value in invalid.values():
            send(value)

        # 2. Base normale : 40 mesures uniques (FC 75 ± 2) + 5 doublons d'event_id.
        unique_ids = []
        for i in range(40):
            e = event(rng.gauss(75, 2), now())
            unique_ids.append(e["event_id"])
            send(e)
            if i % 8 == 0:
                send(e)  # doublon exact, doit être éliminé par dropDuplicatesWithinWatermark
            time.sleep(0.25)
        duplicates_sent = len(range(0, 40, 8))

        # 3. Pic statistique sous le seuil d'alerte (FC 105 < 110) -> alerte Z-score seule.
        t_z = time.time()
        send(event(105, now()))
        time.sleep(1)

        # 4. Dépassement de seuil critique répété 4 fois (FC 140 > 130) -> 1 seule alerte après anti-rafale.
        t0_wall = time.time()
        crit_ts = now()
        results["publication_alerte_critique_utc"] = iso(crit_ts)
        send(event(140, crit_ts))
        for _ in range(3):
            time.sleep(0.5)
            send(event(140, now()))
        sent_valid = 40 + 1 + 4

        # --- Vérifications et délais ---------------------------------------------------
        raw_seen = wait_for(lambda: len(watchers["vitals.raw"].messages) >= sent_valid + duplicates_sent + len(invalid), 15)
        check("R2 ingestion Kafka vitals.raw", raw_seen,
              {"messages_publies": sent_valid + duplicates_sent + len(invalid),
               "lus_sur_vitals.raw": len(watchers["vitals.raw"].messages)})

        dlq = wait_for(lambda: len(watchers["vitals.dlq"].messages) >= len(invalid) and watchers["vitals.dlq"].messages, args.timeout)
        reasons = sorted(m.get("reason") for _, m in watchers["vitals.dlq"].messages if isinstance(m, dict))
        check("R3/R4 validation et DLQ (6 motifs)", sorted(invalid) == reasons,
              {"attendus": sorted(invalid), "recus": reasons,
               "evenement_original_conserve": all("event" in m for _, m in watchers["vitals.dlq"].messages if isinstance(m, dict))})
        if dlq:
            results["delays_s"]["publication -> vitals.dlq"] = round(watchers["vitals.dlq"].messages[-1][0] - t_dlq, 2)

        def crit_alert_in(watcher):
            return [m for ts, m in watcher.messages if isinstance(m, dict) and m.get("source") == "rule"
                    and m.get("metric") == "heart_rate" and m.get("severity") == "CRITICAL"]

        first_raw = wait_for(lambda: crit_alert_in(watchers["alerts.raw"]), args.timeout)
        t_raw = next((ts for ts, m in watchers["alerts.raw"].messages if m in (first_raw or [])), None)

        def mongo_alert():
            return mongo.alerts.find_one({"patient_id": patient, "source": "rule", "metric": "heart_rate"})
        doc = wait_for(mongo_alert, args.timeout, 0.1)
        t_mongo = time.time() if doc else None

        first_alert = wait_for(lambda: crit_alert_in(watchers["alerts"]), args.timeout)
        t_alerts = next((ts for ts, m in watchers["alerts"].messages if m in (first_alert or [])), None)

        def es_alert():
            r = requests.post(f"{ES}/alerts-*/_search", timeout=10, json={
                "query": {"bool": {"filter": [{"term": {"patient_id": patient}}, {"term": {"source": "rule"}}]}}})
            hits = r.json().get("hits", {}).get("hits", [])
            return hits
        es_hits = wait_for(es_alert, args.timeout, 0.25)
        t_es = time.time() if es_hits else None

        def api_alert():
            r = http.get(f"{API}/dashboard/alerts", params={"limit": 500}, timeout=10)
            return [a for a in r.json() if a.get("patient_id") == patient and a.get("source") == "rule"]
        api_hits = wait_for(api_alert, args.timeout, 0.25)
        t_api = time.time() if api_hits else None

        def kibana_alert():
            r = requests.post(f"{KIBANA}/api/console/proxy", params={"path": "alerts-*/_count", "method": "POST"},
                              headers={"kbn-xsrf": "true"}, timeout=10,
                              json={"query": {"bool": {"filter": [{"term": {"patient_id": patient}},
                                                                  {"term": {"source": "rule"}}]}}})
            return r.ok and r.json().get("count", 0) > 0
        kib = wait_for(kibana_alert, args.timeout, 0.5)
        t_kib = time.time() if kib else None

        for label, t in [("Spark : alerte publiée sur alerts.raw", t_raw), ("MongoDB : alerte écrite", t_mongo),
                         ("Kafka : alerte filtrée sur alerts", t_alerts), ("Elasticsearch : alerte indexée", t_es),
                         ("Kibana : alerte visible (proxy console)", t_kib), ("API FastAPI : alerte servie", t_api)]:
            results["delays_s"][f"publication -> {label}"] = round(t - t0_wall, 2) if t else None

        check("R6 alerte par seuil (FC 140 -> CRITICAL)", bool(doc) and doc.get("severity") == "CRITICAL",
              {k: doc.get(k) for k in ("patient_id", "metric", "value", "severity", "source", "rule", "ward", "status")} if doc else None)

        z = wait_for(lambda: list(mongo.alerts.find({"patient_id": patient, "source": "zscore"}, {"_id": 0})), 30)
        z_spike = [a for a in (z or []) if a.get("value") == 105.0]
        check("R6 alerte statistique Z-score (FC 105, sous le seuil)", bool(z_spike),
              {"alertes_zscore": [{k: a.get(k) for k in ("metric", "value", "severity", "rule")} for a in (z or [])][:4],
               "aucune_alerte_seuil_pour_105": mongo.alerts.count_documents({"patient_id": patient, "source": "rule", "value": 105.0}) == 0})

        time.sleep(6)
        raw_rule = len(crit_alert_in(watchers["alerts.raw"]))
        kept_rule = mongo.alerts.count_documents({"patient_id": patient, "source": "rule", "metric": "heart_rate", "severity": "CRITICAL"})
        check("R6 anti-rafale (4 dépassements -> 1 alerte)", raw_rule == 4 and kept_rule == 1,
              {"alerts.raw (avant filtre)": raw_rule, "MongoDB alerts (après filtre)": kept_rule})

        check("R7 alerte MongoDB -> Kafka alerts -> Logstash -> Elasticsearch", bool(first_alert) and bool(es_hits),
              {"topic_alerts": len(first_alert or []), "es_index": es_hits[0]["_index"] if es_hits else None,
               "es_id_deterministe": es_hits[0]["_id"] if es_hits else None})
        check("Kibana : données d'alerte interrogeables", bool(kib), {"proxy_console_count>0": bool(kib)})
        check("API : alerte du patient de test servie à l'admin", bool(api_hits), {"nb": len(api_hits or [])})

        # 5. Agrégats 1 min / 5 min et déduplication.
        def aggs():
            docs = list(mongo.vitals_agg.find({"patient_id": patient}, {"_id": 0}))
            best = max((d["event_count"] for d in docs if d["window_size"] == "1m"), default=0)
            return docs if best >= sent_valid else None
        agg_docs = wait_for(aggs, 60, 1) or list(mongo.vitals_agg.find({"patient_id": patient}, {"_id": 0}))
        sizes = sorted({d["window_size"] for d in agg_docs})
        max_1m = max((d["event_count"] for d in agg_docs if d["window_size"] == "1m"), default=0)
        check("R6 agrégats fenêtres 1m et 5m", sizes == ["1m", "5m"],
              {"fenetres": sizes, "nb_documents": len(agg_docs),
               "exemple": {k: agg_docs[0].get(k) for k in ("window_size", "window_start", "window_end", "event_count", "avg_heart_rate", "max_heart_rate")} if agg_docs else None})
        check("R5 déduplication par event_id", max_1m == sent_valid,
              {"evenements_valides_uniques": sent_valid, "doublons_envoyes": duplicates_sent, "event_count_max_1m": max_1m})
        agg_kafka = len(watchers["vitals.agg"].messages)
        es_agg = requests.post(f"{ES}/vitals-agg-*/_count", timeout=10, json={"query": {"term": {"patient_id": patient}}}).json().get("count")
        check("R7 agrégats -> vitals.agg -> Elasticsearch", agg_kafka > 0 and (es_agg or 0) > 0,
              {"messages_vitals.agg": agg_kafka, "documents_es_vitals-agg": es_agg})
    finally:
        for w in watchers.values():
            w.close()

    results["summary"] = {"ok": sum(c["ok"] for c in checks.values()), "total": len(checks)}
    print(json.dumps(results["delays_s"], ensure_ascii=False, indent=1))
    print(f"{results['summary']['ok']}/{results['summary']['total']} contrôles OK")
    if args.out:
        Path(args.out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out).write_text(json.dumps(results, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    return 0 if results["summary"]["ok"] == results["summary"]["total"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
