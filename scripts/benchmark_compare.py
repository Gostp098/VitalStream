"""Compare des résultats de scripts/benchmark.py en tableau Markdown.

Usage : python scripts/benchmark_compare.py benchmarks/results/00_baseline_5min.json benchmarks/results/05_final_5min.json
"""
import json
import sys
from pathlib import Path


def batch_stats(res):
    """p50 / p95 max sur l'ensemble des requêtes Spark (pire requête)."""
    qs = res["spark"]["queries"].values()
    p50 = max((q["trigger_ms"].get("p50") or 0) for q in qs) if qs else None
    p95 = max((q["trigger_ms"].get("p95") or 0) for q in qs) if qs else None
    return p50, p95


def lat(res, key, field="p50"):
    v = res["latency_s"].get(key, {})
    return v.get(field)


def cont(res, needle, field):
    for name, v in res["containers"].items():
        if needle in name:
            return v[field]
    return None


def fmt(v, unit=""):
    if v is None:
        return "-"
    if isinstance(v, float):
        v = round(v, 1)
    return f"{v}{unit}"


def main():
    results = [json.loads(Path(p).read_text(encoding="utf-8")) for p in sys.argv[1:]]
    rows = [
        ("Requêtes Spark", lambda r: len(r["spark"]["queries"]), ""),
        ("Batch Spark p50 (pire requête)", lambda r: batch_stats(r)[0], " ms"),
        ("Batch Spark p95 (pire requête)", lambda r: batch_stats(r)[1], " ms"),
        ("Avertissements « falling behind »", lambda r: r["spark"]["falling_behind_warnings"], ""),
        ("Débit vitals.raw", lambda r: r["kafka_rate_during_sim_msg_s"]["vitals.raw"], " msg/s"),
        ("Lag Logstash p95 / max", lambda r: f"{r['logstash_lag'].get('p95')} / {r['logstash_lag'].get('max')}", ""),
        ("Alerte -> MongoDB p50", lambda r: lat(r, "mongo_alert"), " s"),
        ("Alerte -> MongoDB p95", lambda r: lat(r, "mongo_alert", "p95"), " s"),
        ("Alerte -> Elasticsearch p50", lambda r: lat(r, "es_alert"), " s"),
        ("Alerte -> Elasticsearch p95", lambda r: lat(r, "es_alert", "p95"), " s"),
        ("Agrégat 1m : 1re écriture MongoDB p50", lambda r: lat(r, "mongo_agg_1m_first"), " s"),
        ("Agrégat 1m : 1re écriture ES p50", lambda r: lat(r, "es_agg_1m_first"), " s"),
        ("Agrégat 1m : finalisation MongoDB p50", lambda r: lat(r, "mongo_agg_1m_final"), " s"),
        ("Agrégat 1m : finalisation ES p50", lambda r: lat(r, "es_agg_1m_final"), " s"),
    ]
    for c in ("spark", "kafka", "elasticsearch", "logstash", "mongodb", "kibana"):
        rows.append((f"CPU {c} moyen / max", lambda r, c=c: f"{fmt(cont(r, c, 'cpu_pct_mean'))} / {fmt(cont(r, c, 'cpu_pct_max'))}", " %"))
        rows.append((f"RAM {c} max", lambda r, c=c: cont(r, c, "mem_mib_max"), " Mio"))

    print("| Mesure | " + " | ".join(r["label"] for r in results) + " |")
    print("|---|" + "---:|" * len(results))
    for title, fn, unit in rows:
        cells = []
        for r in results:
            try:
                cells.append(fmt(fn(r), unit))
            except (KeyError, TypeError, ValueError):
                cells.append("-")
        print(f"| {title} | " + " | ".join(cells) + " |")


if __name__ == "__main__":
    main()
