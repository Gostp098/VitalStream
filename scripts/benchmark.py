"""Banc de mesure VitalStream : charge simulateur + métriques pipeline.

Envoie une charge simulée dans vitals.raw et relève pendant le run :
- débit Kafka par topic (offsets de fin avant/après) ;
- durée des micro-batchs Spark (logs [STREAM_PROGRESS]) et avertissements « falling behind » ;
- lag du groupe Logstash toutes les 0,5 s (API admin confluent-kafka depuis l'hôte) ;
- latence d'apparition des alertes (MongoDB, Elasticsearch) par rapport au ts de l'événement ;
- fraîcheur des agrégats : 1re apparition - début de fenêtre, dernière mise à jour - fin de fenêtre ;
- CPU et RAM de chaque conteneur (docker stats).

Usage (depuis la racine du projet, pile Docker démarrée) :
  python scripts/benchmark.py --label baseline --patients 50 --duration 300 --out benchmarks/results
"""
import argparse
import json
import statistics
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import requests
from confluent_kafka import ConsumerGroupTopicPartitions
from confluent_kafka import TopicPartition as TP
from confluent_kafka.admin import AdminClient, OffsetSpec
from kafka import KafkaConsumer, TopicPartition
from pymongo import MongoClient

BOOT = "localhost:9092"
MONGO = "mongodb://localhost:27018"
ES = "http://localhost:9200"
TOPICS = ["vitals.raw", "vitals.agg", "alerts.raw", "alerts", "vitals.dlq"]
SPARK = "vitalstream-spark-1"
LOGSTASH_GROUP = "logstash-vitalstream"
LAG_INTERVAL = 0.5      # secondes entre deux mesures de lag
ADMIN_TIMEOUT = 5       # délai maximum d'un appel admin Kafka (s)


def iso(dt):
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def parse_ts(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def pct(values, p):
    if not values:
        return None
    v = sorted(values)
    k = max(0, min(len(v) - 1, round(p / 100 * (len(v) - 1))))
    return v[k]


def summary(values):
    if not values:
        return {"n": 0}
    return {"n": len(values), "p50": round(pct(values, 50), 2), "p95": round(pct(values, 95), 2),
            "max": round(max(values), 2), "mean": round(statistics.mean(values), 2)}


def end_offsets(consumer):
    out = {}
    for t in TOPICS:
        parts = consumer.partitions_for_topic(t) or set()
        tps = [TopicPartition(t, p) for p in parts]
        out[t] = sum(consumer.end_offsets(tps).values()) if tps else 0
    return out


def parse_mem(s):
    v = s.split("/")[0].strip()
    for unit, f in (("GiB", 1024), ("MiB", 1), ("KiB", 1 / 1024), ("B", 1 / 1024 / 1024)):
        if v.endswith(unit):
            return float(v[: -len(unit)]) * f
    return 0.0


class Sampler:
    def __init__(self, t0, stop):
        self.t0, self.stop = t0, stop
        self.stats = {}          # conteneur -> {"cpu": [], "mem": []}
        self.logstash_lag = []
        self.seen = {}           # clé -> (latence s, type)
        # *_alert : apparition - ts de l'événement (latence bout en bout)
        # *_agg_<taille>_first : première apparition - début de fenêtre (fraîcheur des agrégats)
        # *_agg_<taille>_final : dernière mise à jour vue - fin de fenêtre (finalisation)
        self.lat = {"mongo_alert": [], "es_alert": []}
        self.agg_seen = {}       # (sink, patient, window_start, size) -> [first_seen, last_change, window_end, payload]
        self.errors = []

    def docker_stats(self):
        while not self.stop.is_set():
            try:
                out = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{json .}}"],
                                     capture_output=True, text=True, timeout=30).stdout
                for line in out.splitlines():
                    d = json.loads(line)
                    s = self.stats.setdefault(d["Name"], {"cpu": [], "mem": []})
                    s["cpu"].append(float(d["CPUPerc"].rstrip("%")))
                    s["mem"].append(parse_mem(d["MemUsage"]))
            except Exception as exc:  # noqa: BLE001
                self.errors.append(f"stats: {exc}")
            self.stop.wait(5)

    def lag(self):
        """
        Lag du groupe Logstash, échantillonné toutes les LAG_INTERVAL secondes
        depuis l'hôte avec l'API admin de confluent-kafka (un seul client
        réutilisé). Contrairement à kafka-consumer-groups.sh, aucune JVM n'est
        lancée dans le conteneur Kafka : son CPU n'est pas faussé par la mesure.
        """
        admin = AdminClient({"bootstrap.servers": BOOT})
        group = [ConsumerGroupTopicPartitions(LOGSTASH_GROUP)]
        while not self.stop.is_set():
            try:
                committed = admin.list_consumer_group_offsets(group, request_timeout=ADMIN_TIMEOUT)[
                    LOGSTASH_GROUP].result(timeout=ADMIN_TIMEOUT).topic_partitions
                tps = [TP(tp.topic, tp.partition) for tp in committed]
                if tps:
                    ends = admin.list_offsets({tp: OffsetSpec.latest() for tp in tps},
                                              request_timeout=ADMIN_TIMEOUT)
                    total = 0
                    for tp in committed:
                        end = ends[TP(tp.topic, tp.partition)].result(timeout=ADMIN_TIMEOUT).offset
                        total += max(0, end - tp.offset) if tp.offset >= 0 else 0
                    self.logstash_lag.append(total)
            except Exception as exc:  # noqa: BLE001
                self.errors.append(f"lag: {exc}")
            self.stop.wait(LAG_INTERVAL)

    def sinks(self):
        db = MongoClient(MONGO)["vitalstream"]
        t0s = iso(self.t0)
        while not self.stop.is_set():
            now = datetime.now(timezone.utc)
            try:
                for a in db.alerts.find({"ts": {"$gte": t0s}}, {"patient_id": 1, "ts": 1, "metric": 1, "source": 1}):
                    k = ("ma", a["patient_id"], a["ts"], a["metric"], a["source"])
                    if k not in self.seen:
                        self.seen[k] = 1
                        self.lat["mongo_alert"].append((now - parse_ts(a["ts"])).total_seconds())
                for a in db.vitals_agg.find({"window_start": {"$gte": t0s}},
                                            {"_id": 0, "patient_id": 1, "window_start": 1, "window_end": 1,
                                             "window_size": 1, "event_count": 1}):
                    self._agg("mongo", a, now)
                r = requests.post(f"{ES}/alerts-*/_search", json={
                    "size": 10000, "_source": ["ts"], "query": {"range": {"@timestamp": {"gte": t0s}}}}, timeout=30).json()
                for h in r.get("hits", {}).get("hits", []):
                    k = ("es_alert", h["_id"])
                    if k not in self.seen:
                        self.seen[k] = 1
                        self.lat["es_alert"].append((now - parse_ts(h["_source"]["ts"])).total_seconds())
                r = requests.post(f"{ES}/vitals-agg-*/_search", json={
                    "size": 10000, "_source": ["patient_id", "window_start", "window_end", "window_size", "event_count"],
                    "query": {"range": {"@timestamp": {"gte": t0s}}}}, timeout=30).json()
                for h in r.get("hits", {}).get("hits", []):
                    self._agg("es", h["_source"], now)
            except Exception as exc:  # noqa: BLE001
                self.errors.append(f"sinks: {exc}")
            self.stop.wait(2)

    def _agg(self, sink, a, now):
        k = (sink, a["patient_id"], a["window_start"], a.get("window_size"))
        rec = self.agg_seen.get(k)
        if rec is None:
            self.agg_seen[k] = [now, now, a["window_end"], a.get("event_count")]
        elif rec[3] != a.get("event_count"):
            rec[1], rec[3] = now, a.get("event_count")

    def agg_latencies(self):
        out = {}
        for (sink, _pid, ws, size), (first, last, we, _n) in self.agg_seen.items():
            out.setdefault(f"{sink}_agg_{size}_first", []).append((first - parse_ts(ws)).total_seconds())
            out.setdefault(f"{sink}_agg_{size}_final", []).append((last - parse_ts(we)).total_seconds())
        return out


def spark_progress(since):
    out = subprocess.run(["docker", "logs", "--since", since, SPARK], capture_output=True, text=True,
                         encoding="utf-8", errors="replace")
    text = out.stdout + out.stderr
    per_query, behind, errors = {}, 0, 0
    for line in text.splitlines():
        if "falling behind" in line:
            behind += 1
        if "Traceback" in line or " ERROR " in line:
            errors += 1
        if line.startswith("[STREAM_PROGRESS] "):
            try:
                p = json.loads(line[len("[STREAM_PROGRESS] "):])
            except json.JSONDecodeError:
                continue
            q = per_query.setdefault(p.get("name") or p["id"], {"trigger_ms": [], "rows": 0, "batches": 0, "behind": []})
            q["trigger_ms"].append(p["durationMs"].get("triggerExecution", 0))
            q["rows"] += p.get("numInputRows", 0)
            q["batches"] += 1
            for s in p.get("sources", []):
                m = s.get("metrics", {}).get("maxOffsetsBehindLatest")
                if m is not None:
                    q["behind"].append(float(m))
    return per_query, behind, errors


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--label", required=True)
    ap.add_argument("--patients", type=int, default=50)
    ap.add_argument("--duration", type=int, default=300)
    ap.add_argument("--drain", type=int, default=90, help="secondes d'observation après la fin du simulateur")
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    out = Path(args.out); out.mkdir(parents=True, exist_ok=True)

    cons = KafkaConsumer(bootstrap_servers=BOOT)
    off0 = end_offsets(cons)
    t0 = datetime.now(timezone.utc)
    stop = threading.Event()
    s = Sampler(t0, stop)
    threads = [threading.Thread(target=f, daemon=True) for f in (s.docker_stats, s.lag, s.sinks)]
    for t in threads:
        t.start()

    print(f"[{args.label}] début {iso(t0)} : {args.patients} patients, {args.duration}s", flush=True)
    sim = subprocess.run([sys.executable, "simulator/simulator.py", "--patients", str(args.patients),
                          "--duration", str(args.duration), "--episode-rate", "0.005", "--corrupt-rate", "0.005",
                          "--kafka", "--kafka-server", BOOT], capture_output=True, text=True)
    t_sim_end = datetime.now(timezone.utc)
    off_sim = end_offsets(cons)
    sim_secs = (t_sim_end - t0).total_seconds()
    print(f"simulateur terminé en {sim_secs:.0f}s ; drain {args.drain}s", flush=True)
    stop.wait(args.drain)
    stop.set()
    for t in threads:
        t.join(timeout=40)
    off1 = end_offsets(cons)
    per_query, behind, spark_errors = spark_progress(iso(t0))

    res = {
        "label": args.label, "start": iso(t0), "sim_seconds": round(sim_secs, 1),
        "simulator_tail": sim.stdout.strip().splitlines()[-2:],
        "kafka_msgs": {t: off1[t] - off0[t] for t in TOPICS},
        "kafka_rate_during_sim_msg_s": {t: round((off_sim[t] - off0[t]) / sim_secs, 1) for t in TOPICS},
        "spark": {
            "falling_behind_warnings": behind, "error_lines": spark_errors,
            "queries": {q: {"batches": v["batches"], "rows": v["rows"], "trigger_ms": summary(v["trigger_ms"]),
                            "max_offsets_behind": max(v["behind"]) if v["behind"] else None}
                        for q, v in sorted(per_query.items())},
        },
        "logstash_lag": summary(s.logstash_lag),
        "lag_method": f"confluent-kafka AdminClient depuis l'hôte, toutes les {LAG_INTERVAL}s",
        "latency_s": {k: summary(v) for k, v in {**s.lat, **s.agg_latencies()}.items()},
        "containers": {n: {"cpu_pct_mean": round(statistics.mean(v["cpu"]), 1), "cpu_pct_max": round(max(v["cpu"]), 1),
                           "mem_mib_mean": round(statistics.mean(v["mem"])), "mem_mib_max": round(max(v["mem"]))}
                       for n, v in sorted(s.stats.items()) if v["cpu"]},
        "sampler_errors": s.errors[:10],
    }
    (out / f"{args.label}.json").write_text(json.dumps(res, indent=2), encoding="utf-8")
    print(json.dumps(res, indent=2))


if __name__ == "__main__":
    main()
