"""Endpoints de synthèse et de dossier patient : calculs côté serveur et périmètre RBAC."""
from datetime import datetime, timedelta, timezone

import mongomock
import pytest
from fastapi.testclient import TestClient

from app import main  # main d'abord : il enregistre le routeur de insights (sinon import circulaire)
from app import insights  # noqa: E402

PASSWORD = "Strong-test-pass-123!"


def iso(dt):
    return dt.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


NOW = datetime.now(timezone.utc)


@pytest.fixture
def api(monkeypatch):
    client = mongomock.MongoClient()
    db = client["vitalstream_insights_tests"]
    monkeypatch.setattr(main, "mongo", client)
    monkeypatch.setattr(main, "db", db)
    for name, coll in (("users", "users"), ("sessions", "sessions"), ("patients", "patients"),
                       ("alerts", "alerts"), ("vitals", "vitals_agg"), ("departments", "departments")):
        monkeypatch.setattr(main, name, db[coll])
    insights._cache.clear()
    seed(db)
    with TestClient(main.app) as http:
        yield http, db
    client.close()


def seed(db):
    db.patients.insert_many([
        {"patient_id": "P-0001", "ward": "cardiologie", "age": 60, "sex": "M"},
        {"patient_id": "P-0002", "ward": "urgences", "age": 40, "sex": "F"},
        {"patient_id": "P-0003", "ward": "urgences", "age": 30, "sex": "F"},
        {"patient_id": "P-0004", "ward": "pediatrie", "age": 8, "sex": "M"},
    ])
    alerts = []
    # Cardiologie : 3 critiques récentes + 30 avertissements anciens (au-delà de 200 lignes de page).
    for i in range(3):
        alerts.append(("P-0001", "cardiologie", "CRITICAL", "heart_rate", "rule", NOW - timedelta(minutes=10 + i)))
    for i in range(30):
        alerts.append(("P-0001", "cardiologie", "WARNING", "spo2", "zscore", NOW - timedelta(hours=30, minutes=i)))
    # Urgences : 1 critique récente (P-0002), 2 avertissements récents (P-0003).
    alerts.append(("P-0002", "urgences", "CRITICAL", "spo2", "rule", NOW - timedelta(minutes=5)))
    alerts.append(("P-0003", "urgences", "WARNING", "temperature", "zscore", NOW - timedelta(minutes=7)))
    alerts.append(("P-0003", "urgences", "WARNING", "temperature", "zscore", NOW - timedelta(minutes=8)))
    db.alerts.insert_many([{"patient_id": p, "ward": w, "severity": s, "metric": m, "source": src,
                            "value": 1.0, "status": "open", "ts": iso(t)} for p, w, s, m, src, t in alerts])
    db.vitals_agg.insert_many([
        {"patient_id": "P-0002", "ward": "urgences", "window_size": "1m", "window_start": iso(NOW - timedelta(minutes=m)),
         "avg_heart_rate": 80 + m, "avg_spo2": 97, "avg_temperature": 36.8, "avg_bp_sys": 120, "avg_bp_dia": 78,
         "avg_resp_rate": 16} for m in range(5)
    ] + [{"patient_id": "P-0001", "ward": "cardiologie", "window_size": "1m",
          "window_start": iso(NOW - timedelta(minutes=1)), "avg_heart_rate": 70}])
    for email, role, departments, patient_ids in (
            ("admin@example.com", main.Role.ADMIN, [], []),
            ("nurse@example.com", main.Role.NURSE, ["urgences"], []),
            ("doc@example.com", main.Role.PHYSICIAN, [], ["P-0001"]),
            ("empty@example.com", main.Role.NURSE, [], [])):
        db.users.insert_one({"email": email, "full_name": email.split("@")[0],
                             "password_hash": main.password_hash.hash(PASSWORD), "role": role,
                             "departments": departments, "patient_ids": patient_ids, "active": True,
                             "created_at": NOW})


def login(email):
    client = TestClient(main.app)
    assert client.post("/auth/login", json={"email": email, "password": PASSWORD}).status_code == 200
    return client


def test_new_endpoints_require_authentication(api):
    http, _ = api
    for url in ("/stats/summary", "/stats/alerts-timeseries", "/stats/alerts-by-ward", "/stats/top-patients",
                "/alerts", "/patients/search", "/patients/P-0001", "/patients/P-0001/vitals", "/pipeline/health"):
        assert http.get(url).status_code == 401, url


def test_summary_counts_whole_period_and_respects_scope(api):
    admin = login("admin@example.com").get("/stats/summary").json()
    assert (admin["critical"], admin["warning"], admin["patients_at_risk"]) == (4, 32, 2)
    assert admin["patients_in_scope"] == 4
    nurse = login("nurse@example.com").get("/stats/summary").json()
    assert (nurse["critical"], nurse["warning"], nurse["patients_at_risk"], nurse["patients_in_scope"]) == (1, 2, 1, 2)
    # Dernière donnée : dernière fenêtre 1 min du périmètre (urgences), pas celle de cardiologie.
    assert nurse["last_data_ts"] == iso(NOW)[:16] + nurse["last_data_ts"][16:]
    empty = login("empty@example.com").get("/stats/summary").json()
    assert (empty["critical"], empty["warning"], empty["patients_in_scope"], empty["last_data_ts"]) == (0, 0, 0, None)


def test_summary_period_filter(api):
    recent = login("admin@example.com").get("/stats/summary?hours=24").json()
    assert (recent["critical"], recent["warning"]) == (4, 2)


def test_timeseries_and_by_ward_are_scoped(api):
    nurse = login("nurse@example.com")
    series = nurse.get("/stats/alerts-timeseries?hours=24").json()["series"]
    assert sum(b["CRITICAL"] for b in series) == 1 and sum(b["WARNING"] for b in series) == 2
    assert len(series) >= 24  # tranches vides incluses
    assert nurse.get("/stats/alerts-by-ward").json() == [{"ward": "urgences", "CRITICAL": 1, "WARNING": 2, "total": 3}]
    by_ward = login("admin@example.com").get("/stats/alerts-by-ward").json()
    assert [r["ward"] for r in by_ward] == ["cardiologie", "urgences"]  # trié par total décroissant


def test_top_patients_ranked_by_recent_criticals(api):
    top = login("admin@example.com").get("/stats/top-patients?limit=5").json()
    assert [p["patient_id"] for p in top] == ["P-0001", "P-0002", "P-0003"]
    assert top[0]["risk"] == "high" and top[2]["risk"] == "moderate"
    assert [p["patient_id"] for p in login("nurse@example.com").get("/stats/top-patients").json()] == ["P-0002", "P-0003"]


def test_alerts_are_paginated_and_counted_on_the_full_filter(api):
    admin = login("admin@example.com")
    page = admin.get("/alerts?size=10&page=2").json()
    assert page["total"] == 36 and page["pages"] == 4 and len(page["items"]) == 10
    assert page["counts"] == {"CRITICAL": 4, "WARNING": 32}
    filtered = admin.get("/alerts?severity=CRITICAL&size=2").json()
    assert filtered["total"] == 4 and len(filtered["items"]) == 2
    assert filtered["counts"] == {"CRITICAL": 4, "WARNING": 32}  # compteurs hors filtre de gravité
    by_source = admin.get("/alerts?source=zscore&ward=urgences").json()
    assert by_source["total"] == 2 and by_source["counts"] == {"CRITICAL": 0, "WARNING": 2}
    assert admin.get("/alerts?hours=24").json()["total"] == 6
    asc = admin.get("/alerts?sort=ts&order=asc&size=1").json()["items"][0]
    assert asc["metric"] == "spo2" and asc["severity"] == "WARNING"
    assert admin.get("/alerts?sort=password_hash").status_code == 422


def test_alerts_scope_cannot_be_widened_by_filters(api):
    nurse = login("nurse@example.com")
    assert nurse.get("/alerts").json()["total"] == 3
    assert nurse.get("/alerts?ward=cardiologie").json()["total"] == 0
    assert nurse.get("/alerts?patient=P-0001").json()["total"] == 0
    doc = login("doc@example.com").get("/alerts").json()
    assert doc["total"] == 33 and {a["patient_id"] for a in doc["items"]} == {"P-0001"}
    assert login("nurse@example.com").get("/alerts/facets").json()["ward"] == ["urgences"]


def test_patient_search_risk_and_scope(api):
    admin = login("admin@example.com").get("/patients/search").json()
    assert admin["total"] == 4
    assert [p["patient_id"] for p in admin["items"]] == ["P-0001", "P-0002", "P-0003", "P-0004"]
    assert [p["risk"] for p in admin["items"]] == ["high", "high", "moderate", "low"]
    assert admin["items"][0]["alerts_total"] == 33 and "latest_vitals" not in admin["items"][0]
    nurse = login("nurse@example.com")
    assert [p["patient_id"] for p in nurse.get("/patients/search").json()["items"]] == ["P-0002", "P-0003"]
    assert nurse.get("/patients/search?q=0003").json()["total"] == 1
    assert nurse.get("/patients/search?risk=moderate").json()["items"][0]["patient_id"] == "P-0003"
    assert login("admin@example.com").get("/patients/search?risk=low").json()["total"] == 1
    page2 = login("admin@example.com").get("/patients/search?size=3&page=2").json()
    assert [p["patient_id"] for p in page2["items"]] == ["P-0004"]


def test_patient_detail_and_vitals_hide_out_of_scope_patients(api):
    nurse = login("nurse@example.com")
    assert nurse.get("/patients/P-0001").status_code == 404
    assert nurse.get("/patients/P-0001/vitals").status_code == 404
    detail = nurse.get("/patients/P-0002").json()
    assert detail["risk"] == "high" and detail["alerts_critical"] == 1
    vitals = nurse.get("/patients/P-0002/vitals?hours=1").json()
    assert len(vitals["points"]) == 5
    assert [p["t"] for p in vitals["points"]] == sorted(p["t"] for p in vitals["points"])
    assert vitals["points"][-1]["heart_rate"] == 80
    assert vitals["alerts"][0]["severity"] == "CRITICAL"
    assert vitals["thresholds"]["heart_rate"]["critical"]["high"] == 130


def test_pipeline_health_reports_services_and_progress(api, monkeypatch):
    _, db = api
    monkeypatch.setattr(insights, "http_check", lambda url: {"status": "up", "detail": "ok"})
    monkeypatch.setattr(insights, "tcp_check", lambda host, port: {"status": "down", "detail": "fermé"})
    monkeypatch.setattr(insights, "kafka_snapshot", lambda: {
        "dlq_total": 12, "dlq_reasons": {"invalid_timestamp": 12}, "dlq_sample": 12,
        "logstash_lag": {"alerts": 0, "vitals.agg": 3}})
    minute = NOW.replace(second=0, microsecond=0) - timedelta(minutes=2)
    db.pipeline_progress.insert_many([
        {"query": "agg_1m", "ts": iso(minute + timedelta(seconds=s)), "num_input_rows": 100, "duration_ms": 900}
        for s in (0, 10, 20)])
    health = login("nurse@example.com").get("/pipeline/health").json()
    assert health["services"]["logstash"]["status"] == "down"
    assert health["services"]["kafka"]["status"] == "up"
    assert health["services"]["simulator"]["status"] == "up"
    assert health["kafka"]["dlq_total"] == 12
    assert health["queries"]["agg_1m"]["batches_15min"] == 3
    assert sum(p["events"] for p in health["events_per_minute"]) == 300
    assert len(health["events_per_minute"]) == 60
