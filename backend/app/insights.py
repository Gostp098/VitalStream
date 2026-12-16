"""Endpoints de synthèse, d'alertes paginées, de dossier patient et de santé du pipeline.

Tous les compteurs sont calculés ici par agrégation MongoDB, sur le périmètre RBAC
de l'utilisateur (scoped_filter) et jamais sur un échantillon chargé par le navigateur.
Les horodatages sont des chaînes ISO 8601 UTC (« 2026-12-16T15:10:33.591Z ») :
la comparaison de chaînes est donc chronologique.
"""
from __future__ import annotations

import os
import re
import socket
import time
import urllib.request
import json
from datetime import datetime, timedelta, timezone
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query

from . import main as core

router = APIRouter()

SEVERITIES = ("CRITICAL", "WARNING")
ALERT_SORT_FIELDS = {"ts", "severity", "patient_id", "ward", "metric", "value", "source"}
VITAL_FIELDS = {
    "heart_rate": "avg_heart_rate", "spo2": "avg_spo2", "temperature": "avg_temperature",
    "bp_sys": "avg_bp_sys", "bp_dia": "avg_bp_dia", "resp_rate": "avg_resp_rate",
}
# Copie de config/thresholds.yaml (seuils indicatifs, non cliniques).
THRESHOLDS = {
    "heart_rate": {"warning": {"high": 110, "low": 50}, "critical": {"high": 130, "low": 40}},
    "spo2": {"warning": {"low": 94}, "critical": {"low": 90}},
    "temperature": {"warning": {"high": 38.0, "low": 35.5}, "critical": {"high": 39.5, "low": 35.0}},
    "bp_sys": {"warning": {"high": 160, "low": 95}, "critical": {"high": 180, "low": 85}},
    "resp_rate": {"warning": {"high": 24, "low": 10}, "critical": {"high": 30, "low": 8}},
}
RISK_WINDOW_HOURS = 24


def priority(stats: dict[str, Any]) -> tuple:
    """Ordre de priorité commun (top patients et liste) : critiques 24 h, critiques, total."""
    return (-stats["critical_recent"], -stats["critical"], -stats["warning_recent"], -stats["total"])


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def since(hours: int | None) -> str | None:
    return iso(datetime.now(timezone.utc) - timedelta(hours=hours)) if hours else None


def merge(*parts: dict[str, Any]) -> dict[str, Any]:
    """Combine des filtres MongoDB en conservant chaque contrainte (aucune n'en écrase une autre)."""
    parts = [p for p in parts if p]
    if not parts:
        return {}
    return parts[0] if len(parts) == 1 else {"$and": list(parts)}


def alert_filter(user, *, hours=None, severity=None, ward=None, metric=None, source=None,
                 patient=None, date_from=None, date_to=None) -> dict[str, Any]:
    clauses: list[dict[str, Any]] = [core.scoped_filter(user)]
    start = since(hours)
    if start:
        clauses.append({"ts": {"$gte": start}})
    if date_from:
        clauses.append({"ts": {"$gte": date_from}})
    if date_to:
        clauses.append({"ts": {"$lte": date_to}})
    for field, value in (("severity", severity), ("ward", ward), ("metric", metric), ("source", source)):
        if value:
            clauses.append({field: value})
    if patient:
        clauses.append({"patient_id": {"$regex": re.escape(patient.strip()), "$options": "i"}})
    return merge(*clauses)


def risk_of(stats: dict[str, Any] | None) -> str:
    if not stats:
        return "low"
    if stats.get("critical_recent", 0) > 0:
        return "high"
    if stats.get("warning_recent", 0) > 0:
        return "moderate"
    return "low"


def patient_alert_stats(user, extra: dict[str, Any] | None = None) -> dict[str, dict[str, Any]]:
    """Statistiques d'alertes par patient (périmètre RBAC), récentes = dernières 24 h."""
    recent = since(RISK_WINDOW_HOURS)
    pipeline = [
        {"$match": merge(core.scoped_filter(user), extra or {})},
        {"$sort": {"ts": -1}},
        {"$group": {
            "_id": "$patient_id",
            "total": {"$sum": 1},
            "critical": {"$sum": {"$cond": [{"$eq": ["$severity", "CRITICAL"]}, 1, 0]}},
            "critical_recent": {"$sum": {"$cond": [{"$and": [{"$eq": ["$severity", "CRITICAL"]}, {"$gte": ["$ts", recent]}]}, 1, 0]}},
            "warning_recent": {"$sum": {"$cond": [{"$and": [{"$eq": ["$severity", "WARNING"]}, {"$gte": ["$ts", recent]}]}, 1, 0]}},
            "last": {"$first": "$$ROOT"},
        }},
    ]
    out = {}
    for row in core.alerts.aggregate(pipeline):
        last = row["last"]
        out[row["_id"]] = {
            "total": row["total"], "critical": row["critical"],
            "critical_recent": row["critical_recent"], "warning_recent": row["warning_recent"],
            "ward": last.get("ward"), "last_ts": last.get("ts"), "last_metric": last.get("metric"),
            "last_value": last.get("value"), "last_severity": last.get("severity"),
        }
    return out


# ------------------------------------------------------------------ synthèse
@router.get("/stats/summary")
def stats_summary(user=Depends(core.current_user), hours: int | None = Query(None, ge=1, le=24 * 365)):
    """KPI du tableau de bord : toute la période par défaut, ou les `hours` dernières heures."""
    match = alert_filter(user, hours=hours)
    facet = list(core.alerts.aggregate([
        {"$match": match},
        {"$facet": {
            "by_severity": [{"$group": {"_id": "$severity", "n": {"$sum": 1}}}],
            "critical_patients": [{"$match": {"severity": "CRITICAL"}},
                                  {"$group": {"_id": None, "ids": {"$addToSet": "$patient_id"}}},
                                  {"$project": {"n": {"$size": "$ids"}}}],
            "last_alert": [{"$sort": {"ts": -1}}, {"$limit": 1}, {"$project": {"_id": 0, "ts": 1}}],
        }},
    ]))[0]
    counts = {row["_id"]: row["n"] for row in facet["by_severity"]}
    # Dernière donnée reçue = début de la dernière fenêtre d'une minute (la fin d'une
    # fenêtre de 5 min encore ouverte peut être dans le futur).
    last_window = core.vitals.find_one(merge(core.scoped_filter(user), {"window_size": "1m"}),
                                       {"_id": 0, "window_start": 1}, sort=[("window_start", -1)])
    return {
        "period_hours": hours,
        "critical": counts.get("CRITICAL", 0),
        "warning": counts.get("WARNING", 0),
        "total": sum(counts.values()),
        "patients_at_risk": facet["critical_patients"][0]["n"] if facet["critical_patients"] else 0,
        "patients_in_scope": core.patients.count_documents(core.scoped_filter(user)),
        "last_alert_ts": facet["last_alert"][0]["ts"] if facet["last_alert"] else None,
        "last_data_ts": last_window.get("window_start") if last_window else None,
    }


@router.get("/stats/alerts-timeseries")
def stats_alerts_timeseries(user=Depends(core.current_user), hours: int = Query(24, ge=1, le=24 * 30),
                            bucket: str = Query("hour", pattern="^(hour|10min)$")):
    """Alertes par tranche (heure ou 10 min) et gravité, tranches vides incluses."""
    width = 13 if bucket == "hour" else 15          # "2026-12-16T15" ou "2026-12-16T15:1"
    rows = core.alerts.aggregate([
        {"$match": alert_filter(user, hours=hours)},
        {"$group": {"_id": {"b": {"$substr": ["$ts", 0, width]}, "s": "$severity"}, "n": {"$sum": 1}}},
    ])
    found: dict[str, dict[str, int]] = {}
    for row in rows:
        found.setdefault(row["_id"]["b"], {})[row["_id"]["s"]] = row["n"]
    step = timedelta(hours=1) if bucket == "hour" else timedelta(minutes=10)
    now = datetime.now(timezone.utc)
    cursor = (now - timedelta(hours=hours)).replace(second=0, microsecond=0)
    cursor = cursor.replace(minute=0) if bucket == "hour" else cursor.replace(minute=cursor.minute - cursor.minute % 10)
    series = []
    while cursor <= now:
        key = cursor.strftime("%Y-%m-%dT%H") if bucket == "hour" else cursor.strftime("%Y-%m-%dT%H:%M")[:15]
        counts = found.get(key, {})
        series.append({"bucket": iso(cursor), **{s: counts.get(s, 0) for s in SEVERITIES}})
        cursor += step
    return {"bucket": bucket, "hours": hours, "series": series}


@router.get("/stats/alerts-by-ward")
def stats_alerts_by_ward(user=Depends(core.current_user), hours: int | None = Query(None, ge=1, le=24 * 365)):
    rows = core.alerts.aggregate([
        {"$match": alert_filter(user, hours=hours)},
        {"$group": {"_id": "$ward",
                    "CRITICAL": {"$sum": {"$cond": [{"$eq": ["$severity", "CRITICAL"]}, 1, 0]}},
                    "WARNING": {"$sum": {"$cond": [{"$eq": ["$severity", "WARNING"]}, 1, 0]}},
                    "total": {"$sum": 1}}},
    ])
    data = [{"ward": r["_id"], "CRITICAL": r["CRITICAL"], "WARNING": r["WARNING"], "total": r["total"]} for r in rows]
    return sorted(data, key=lambda r: (-r["total"], str(r["ward"])))


@router.get("/stats/top-patients")
def stats_top_patients(user=Depends(core.current_user), limit: int = Query(5, ge=1, le=50)):
    """Patients du référentiel triés par alertes critiques (24 h, puis total), puis alertes totales."""
    stats = patient_alert_stats(user)
    known = {p["patient_id"]: p for p in core.patients.find(
        merge(core.scoped_filter(user), {"patient_id": {"$in": list(stats)}}), {"_id": 0})}
    ranked = sorted((pid for pid in stats if pid in known), key=lambda pid: (*priority(stats[pid]), pid))
    return [{"patient_id": pid, "ward": known[pid].get("ward"), "age": known[pid].get("age"),
             **stats[pid], "risk": risk_of(stats[pid])} for pid in ranked[:limit]]


# ------------------------------------------------------------------ alertes paginées
@router.get("/alerts")
def list_alerts(user=Depends(core.current_user),
                page: int = Query(1, ge=1), size: int = Query(25, ge=1, le=200),
                severity: str | None = Query(None, pattern="^(CRITICAL|WARNING)$"),
                ward: str | None = None, metric: str | None = None,
                source: str | None = Query(None, pattern="^(rule|zscore)$"),
                patient: str | None = Query(None, max_length=40),
                hours: int | None = Query(None, ge=1, le=24 * 365),
                date_from: str | None = None, date_to: str | None = None,
                sort: str = "ts", order: str = Query("desc", pattern="^(asc|desc)$")):
    if sort not in ALERT_SORT_FIELDS:
        raise HTTPException(status_code=422, detail=f"Tri possible sur : {', '.join(sorted(ALERT_SORT_FIELDS))}")
    common = dict(ward=ward, metric=metric, source=source, patient=patient, hours=hours,
                  date_from=date_from, date_to=date_to)
    match = alert_filter(user, severity=severity, **common)
    total = core.alerts.count_documents(match)
    direction = -1 if order == "desc" else 1
    sort_spec = [(sort, direction)] + ([("ts", -1)] if sort != "ts" else [])
    items = list(core.alerts.find(match, {"_id": 0}).sort(sort_spec).skip((page - 1) * size).limit(size))
    # Compteurs par gravité sur TOUT le filtre (hors filtre de gravité), pas sur la page.
    by_severity = {r["_id"]: r["n"] for r in core.alerts.aggregate([
        {"$match": alert_filter(user, **common)}, {"$group": {"_id": "$severity", "n": {"$sum": 1}}}])}
    return {"items": items, "total": total, "page": page, "size": size,
            "pages": max(1, -(-total // size)),
            "counts": {s: by_severity.get(s, 0) for s in SEVERITIES}}


@router.get("/alerts/facets")
def alert_facets(user=Depends(core.current_user)):
    """Valeurs disponibles pour les filtres, limitées au périmètre."""
    scope = core.scoped_filter(user)
    return {field: sorted(v for v in core.alerts.distinct(field, scope) if v)
            for field in ("ward", "metric", "source")}


# ------------------------------------------------------------------ patients
@router.get("/patients/search")
def search_patients(user=Depends(core.current_user), q: str | None = Query(None, max_length=40),
                    ward: str | None = None, risk: str | None = Query(None, pattern="^(high|moderate|low)$"),
                    page: int = Query(1, ge=1), size: int = Query(25, ge=1, le=100)):
    """Liste triée par risque (patients en alerte d'abord), puis par identifiant."""
    stats = patient_alert_stats(user)
    clauses = [core.scoped_filter(user)]
    if q:
        clauses.append({"patient_id": {"$regex": re.escape(q.strip()), "$options": "i"}})
    if ward:
        clauses.append({"ward": ward})
    by_risk = {"high": [], "moderate": [], "low": []}
    for pid, s in stats.items():
        by_risk[risk_of(s)].append(pid)
    if risk in ("high", "moderate"):
        clauses.append({"patient_id": {"$in": by_risk[risk]}})
    elif risk == "low":
        clauses.append({"patient_id": {"$nin": by_risk["high"] + by_risk["moderate"]}})
    query = merge(*clauses)
    total = core.patients.count_documents(query)

    ranked_ids = sorted(stats, key=lambda pid: (*priority(stats[pid]), pid))
    present = {p["patient_id"] for p in core.patients.find(merge(query, {"patient_id": {"$in": ranked_ids}}), {"patient_id": 1})}
    ranked = [pid for pid in ranked_ids if pid in present]
    offset = (page - 1) * size
    head_ids = ranked[offset:offset + size]
    docs = {p["patient_id"]: p for p in core.patients.find({"patient_id": {"$in": head_ids}}, {"_id": 0})}
    items = [docs[pid] for pid in head_ids]
    remaining = size - len(items)
    if remaining > 0:
        skip = max(0, offset - len(ranked))
        items += list(core.patients.find(merge(query, {"patient_id": {"$nin": ranked}}), {"_id": 0})
                      .sort("patient_id", 1).skip(skip).limit(remaining))
    for p in items:
        s = stats.get(p["patient_id"])
        p.update({"alerts_total": s["total"] if s else 0, "alerts_critical": s["critical"] if s else 0,
                  "critical_recent": s["critical_recent"] if s else 0, "last_alert_ts": s["last_ts"] if s else None,
                  "risk": risk_of(s)})
        for key in ("baseline", "custom_thresholds"):
            p.pop(key, None)
    return {"items": items, "total": total, "page": page, "size": size, "pages": max(1, -(-total // size))}


def scoped_patient(user, patient_id: str) -> dict[str, Any]:
    doc = core.patients.find_one(merge(core.scoped_filter(user), {"patient_id": patient_id}), {"_id": 0})
    if not doc:
        # 404 et non 403 : ne pas révéler l'existence d'un patient hors périmètre.
        raise HTTPException(status_code=404, detail="Patient introuvable dans votre périmètre")
    return doc


@router.get("/patients/{patient_id}")
def patient_detail(patient_id: str, user=Depends(core.current_user)):
    doc = scoped_patient(user, patient_id)
    stats = patient_alert_stats(user, {"patient_id": patient_id}).get(patient_id)
    doc.update({"alerts_total": stats["total"] if stats else 0, "alerts_critical": stats["critical"] if stats else 0,
                "last_alert_ts": stats["last_ts"] if stats else None, "risk": risk_of(stats)})
    return doc


@router.get("/patients/{patient_id}/vitals")
def patient_vitals(patient_id: str, user=Depends(core.current_user), hours: int = Query(1, ge=1, le=72)):
    """Courbes (fenêtres d'une minute), alertes de la période et seuils, pour un patient du périmètre."""
    scoped_patient(user, patient_id)
    start = since(hours)
    projection = {"_id": 0, "window_start": 1, **{f: 1 for f in VITAL_FIELDS.values()}}
    # Les fenêtres d'une minute glissent toutes les 10 s : 360 points/h. Au-delà d'une heure,
    # on ne garde que les fenêtres alignées sur la minute (1 point/min, 1 440 sur 24 h).
    window = {"$gte": start}
    if hours > 1:
        window = {"$gte": start, "$regex": r":00\.000Z$"}
    points = [
        {"t": row["window_start"], **{name: row.get(field) for name, field in VITAL_FIELDS.items()}}
        for row in core.vitals.find(merge(core.scoped_filter(user), {"patient_id": patient_id, "window_size": "1m",
                                                                     "window_start": window}), projection)
        .sort("window_start", 1)
    ]
    alert_rows = list(core.alerts.find(merge(alert_filter(user, hours=hours), {"patient_id": patient_id}),
                                       {"_id": 0, "ts": 1, "metric": 1, "value": 1, "severity": 1, "source": 1})
                      .sort("ts", 1).limit(500))
    return {"patient_id": patient_id, "hours": hours, "points": points, "alerts": alert_rows, "thresholds": THRESHOLDS}


# ------------------------------------------------------------------ santé du pipeline
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
LOGSTASH_GROUP = os.getenv("LOGSTASH_GROUP", "logstash-vitalstream")
SERVICE_CHECKS = {
    "elasticsearch": os.getenv("ES_URL", "http://elasticsearch:9200") + "/_cluster/health",
    "kibana": os.getenv("KIBANA_URL", "http://kibana:5601") + "/api/status",
    "spark": os.getenv("SPARK_UI_URL", "http://spark:4040") + "/api/v1/applications",
}
TCP_CHECKS = {"logstash": (os.getenv("LOGSTASH_HOST", "logstash"), 9600)}
_cache: dict[str, tuple[float, Any]] = {}


def cached(key: str, ttl: float, fn):
    hit = _cache.get(key)
    if hit and time.monotonic() - hit[0] < ttl:
        return hit[1]
    value = fn()
    _cache[key] = (time.monotonic(), value)
    return value


def http_check(url: str) -> dict[str, Any]:
    started = time.monotonic()
    try:
        with urllib.request.urlopen(url, timeout=3) as r:
            body = r.read(4096)
        detail = ""
        if url.endswith("_cluster/health"):
            detail = json.loads(body).get("status", "")
        return {"status": "up", "detail": detail, "response_ms": round((time.monotonic() - started) * 1000)}
    except Exception as exc:  # noqa: BLE001
        return {"status": "down", "detail": str(exc)[:120]}


def tcp_check(host: str, port: int) -> dict[str, Any]:
    try:
        with socket.create_connection((host, port), timeout=2):
            return {"status": "up", "detail": f"port {port} ouvert"}
    except OSError as exc:
        return {"status": "down", "detail": str(exc)[:120]}


def kafka_snapshot() -> dict[str, Any]:
    """Taille et motifs de la DLQ, lag du groupe Logstash. Erreur -> {'error': ...}."""
    from kafka import KafkaAdminClient, KafkaConsumer, TopicPartition

    consumer = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP, request_timeout_ms=5000, consumer_timeout_ms=1500,
                             enable_auto_commit=False, group_id=None)
    admin = None
    try:
        def partitions(topic):
            return [TopicPartition(topic, p) for p in (consumer.partitions_for_topic(topic) or [])]

        dlq_parts = partitions("vitals.dlq")
        end = consumer.end_offsets(dlq_parts)
        begin = consumer.beginning_offsets(dlq_parts)
        dlq_total = sum(end[p] - begin[p] for p in dlq_parts)
        reasons: dict[str, int] = {}
        sample = 0
        if dlq_parts:
            consumer.assign(dlq_parts)
            for p in dlq_parts:
                consumer.seek(p, max(begin[p], end[p] - 500))
            for message in consumer:
                try:
                    reason = json.loads(message.value).get("reason", "inconnu")
                except Exception:  # noqa: BLE001
                    reason = "illisible"
                reasons[reason] = reasons.get(reason, 0) + 1
                sample += 1
                if all(consumer.position(p) >= end[p] for p in dlq_parts):
                    break

        admin = KafkaAdminClient(bootstrap_servers=KAFKA_BOOTSTRAP, request_timeout_ms=5000)
        committed = admin.list_group_offsets(LOGSTASH_GROUP).get(LOGSTASH_GROUP, {})  # API kafka-python 3.x
        lag = {}
        for topic in ("alerts", "vitals.agg"):
            parts = partitions(topic)
            ends = consumer.end_offsets(parts)
            lag[topic] = sum(max(0, ends[p] - (committed[p].offset if p in committed and committed[p].offset >= 0 else ends[p]))
                             for p in parts)
        return {"dlq_total": dlq_total, "dlq_reasons": reasons, "dlq_sample": sample, "logstash_lag": lag}
    finally:
        consumer.close()
        if admin:
            admin.close()


def progress_stats() -> dict[str, Any]:
    window = since(1)
    recent = iso(datetime.now(timezone.utc) - timedelta(minutes=15))
    per_query = {}
    for row in core.db.pipeline_progress.aggregate([
        {"$match": {"ts": {"$gte": recent}}},
        {"$sort": {"ts": 1}},
        {"$group": {"_id": "$query", "batches": {"$sum": 1}, "avg_ms": {"$avg": "$duration_ms"},
                    "max_ms": {"$max": "$duration_ms"}, "last": {"$last": "$$ROOT"}}},
    ]):
        last = row["last"]
        per_query[row["_id"]] = {"batches_15min": row["batches"], "avg_duration_ms": round(row["avg_ms"] or 0),
                                 "max_duration_ms": row["max_ms"], "last_duration_ms": last.get("duration_ms"),
                                 "last_ts": last.get("ts"), "input_rows_per_second": last.get("input_rows_per_second")}
    # Débit d'entrée : lignes lues dans vitals.raw par la requête agg_1m, par minute.
    per_minute = {r["_id"]: r["n"] for r in core.db.pipeline_progress.aggregate([
        {"$match": {"query": "agg_1m", "ts": {"$gte": window}}},
        {"$group": {"_id": {"$substr": ["$ts", 0, 16]}, "n": {"$sum": "$num_input_rows"}}}])}
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    events = [{"minute": iso(now - timedelta(minutes=i)),
               "events": per_minute.get((now - timedelta(minutes=i)).strftime("%Y-%m-%dT%H:%M"), 0)}
              for i in range(59, -1, -1)]
    return {"queries": per_query, "events_per_minute": events}


@router.get("/pipeline/health")
def pipeline_health(_user=Depends(core.current_user)):
    """État technique du pipeline (aucune donnée patient : visible par tout compte actif)."""
    def collect():
        services = {"mongodb": {"status": "up", "detail": "ping"}}
        try:
            core.mongo.admin.command("ping")
        except Exception as exc:  # noqa: BLE001
            services["mongodb"] = {"status": "down", "detail": str(exc)[:120]}
        for name, url in SERVICE_CHECKS.items():
            services[name] = http_check(url)
        for name, (host, port) in TCP_CHECKS.items():
            services[name] = tcp_check(host, port)
        try:
            kafka = kafka_snapshot()
            services["kafka"] = {"status": "up", "detail": KAFKA_BOOTSTRAP}
        except Exception as exc:  # noqa: BLE001
            kafka = {"error": str(exc)[:160]}
            services["kafka"] = {"status": "down", "detail": str(exc)[:120]}
        progress = progress_stats()
        last_minutes = [p["events"] for p in progress["events_per_minute"][-6:-1]]
        services["simulator"] = ({"status": "up", "detail": "flux entrant"} if any(last_minutes)
                                 else {"status": "down", "detail": "aucun événement depuis 5 min"})
        last_window = core.vitals.find_one({}, {"_id": 0, "window_end": 1, "window_start": 1}, sort=[("window_start", -1)])
        last_alert = core.alerts.find_one({}, {"_id": 0, "ts": 1}, sort=[("ts", -1)])
        return {
            "checked_at": iso(datetime.now(timezone.utc)),
            "services": services, **progress, "kafka": kafka,
            "last_window_start": last_window.get("window_start") if last_window else None,
            "last_alert_ts": last_alert.get("ts") if last_alert else None,
        }

    return cached("pipeline_health", 10, collect)
