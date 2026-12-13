from datetime import datetime, timezone

import mongomock
import pytest
from fastapi.testclient import TestClient

from app import main


@pytest.fixture
def api(monkeypatch):
    client = mongomock.MongoClient()
    db = client["vitalstream_auth_tests"]
    monkeypatch.setattr(main, "mongo", client)
    for name in ("users", "sessions", "patients", "alerts", "vitals", "departments"):
        monkeypatch.setattr(main, name, db[name])
    with TestClient(main.app) as http:
        yield http, db
    client.close()


def add_user(db, email, role, *, active=True, departments=None, patient_ids=None):
    return db.users.insert_one({
        "email": email,
        "full_name": email.split("@")[0],
        "password_hash": main.password_hash.hash("Strong-test-pass-123!"),
        "role": role,
        "departments": departments or [],
        "patient_ids": patient_ids or [],
        "active": active,
        "created_at": datetime.now(timezone.utc),
    }).inserted_id


def logged_in_client(app, email):
    client = TestClient(app)
    response = client.post("/auth/login", json={"email": email, "password": "Strong-test-pass-123!"})
    assert response.status_code == 200
    return client, response


def test_signup_requires_approval_and_session_is_http_only_then_revoked(api):
    http, db = api
    admin_id = add_user(db, "admin@example.com", main.Role.ADMIN)

    signup = http.post("/auth/register", json={
        "email": "new-doctor@example.com",
        "password": "Strong-test-pass-123!",
        "full_name": "New Doctor",
    })
    assert signup.status_code == 201
    new_id = signup.json()["user"]["id"]
    assert signup.json()["user"]["active"] is False
    assert http.post("/auth/login", json={
        "email": "new-doctor@example.com", "password": "Strong-test-pass-123!"
    }).status_code == 403
    assert http.post("/auth/register", json={
        "email": "new-doctor@example.com",
        "password": "Strong-test-pass-123!",
        "full_name": "Duplicate Doctor",
    }).status_code == 409
    assert http.post("/auth/register", json={
        "email": "weak@example.com", "password": "short", "full_name": "Weak Pass"
    }).status_code == 422

    admin, _ = logged_in_client(main.app, "admin@example.com")
    approved = admin.patch(
        f"/users/{new_id}",
        json={"active": True},
        headers={"X-Requested-With": "XMLHttpRequest"},
    )
    assert approved.status_code == 200

    doctor = TestClient(main.app)
    login = doctor.post("/auth/login", json={
        "email": "new-doctor@example.com", "password": "Strong-test-pass-123!"
    })
    assert login.status_code == 200
    assert "httponly" in login.headers["set-cookie"].lower()
    assert "secure" not in login.headers["set-cookie"].lower()
    assert doctor.get("/auth/me").json()["email"] == "new-doctor@example.com"

    assert doctor.post(
        "/auth/logout", headers={"X-Requested-With": "XMLHttpRequest"}
    ).status_code == 204
    assert doctor.get("/auth/me").status_code == 401
    assert db.sessions.count_documents({"user_id": admin_id}) == 1
    assert db.sessions.count_documents({"user_id": main.ObjectId(new_id)}) == 0


def test_login_invalid_password_and_unauthorized_routes(api):
    http, db = api
    add_user(db, "doctor@example.com", main.Role.PHYSICIAN)
    assert http.post("/auth/login", json={
        "email": "doctor@example.com", "password": "wrong password"
    }).status_code == 401
    assert http.get("/auth/me").status_code == 401
    assert http.get("/dashboard/overview").status_code == 401
    assert http.post("/auth/logout").status_code == 403
    assert http.post(
        "/auth/logout", headers={"X-Requested-With": "XMLHttpRequest"}
    ).status_code == 401


def test_role_permissions_and_patient_department_isolation(api):
    http, db = api
    patients = [
        {"patient_id": "P-CARD", "ward": "cardiology", "name": "Cardiology"},
        {"patient_id": "P-OR", "ward": "surgery", "name": "Surgery"},
        {"patient_id": "P-REANIM", "ward": "reanimation", "name": "Reanimation"},
    ]
    db.patients.insert_many(patients)
    roles = [
        (main.Role.ADMIN, [], []),
        (main.Role.CHIEF_PHYSICIAN, ["cardiology"], []),
        (main.Role.OPERATING_ROOM_LEAD, ["surgery"], []),
        (main.Role.PHYSICIAN, [], ["P-CARD"]),
        (main.Role.NURSE, ["reanimation"], []),
    ]

    for number, (role, departments, patient_ids) in enumerate(roles):
        email = f"role-{number}@example.com"
        add_user(db, email, role, departments=departments, patient_ids=patient_ids)
        user, _ = logged_in_client(main.app, email)
        if role == main.Role.ADMIN:
            assert user.get("/users").status_code == 200
            assert user.get("/departments").status_code == 200
        else:
            assert user.get("/users").status_code == 403
            assert user.get("/departments").status_code == 403
        response = user.get("/patients")
        assert response.status_code == 200
        ids = {patient["patient_id"] for patient in response.json()}
        expected = {
            main.Role.ADMIN: {"P-CARD", "P-OR", "P-REANIM"},
            main.Role.CHIEF_PHYSICIAN: {"P-CARD", "P-OR", "P-REANIM"},
            main.Role.OPERATING_ROOM_LEAD: {"P-OR"},
            main.Role.PHYSICIAN: {"P-CARD"},
            main.Role.NURSE: {"P-REANIM"},
        }[role]
        assert ids == expected


def test_admin_permission_change_revokes_existing_session(api):
    http, db = api
    target_id = add_user(db, "target@example.com", main.Role.PHYSICIAN, patient_ids=["P-CARD"])
    add_user(db, "admin@example.com", main.Role.ADMIN)
    target, _ = logged_in_client(main.app, "target@example.com")
    admin, _ = logged_in_client(main.app, "admin@example.com")

    assert target.get("/auth/me").status_code == 200
    updated = admin.patch(
        f"/users/{target_id}",
        json={"patient_ids": ["P-OR"]},
        headers={"X-Requested-With": "XMLHttpRequest"},
    )
    assert updated.status_code == 200
    assert target.get("/auth/me").status_code == 401
    assert db.sessions.count_documents({"user_id": target_id}) == 0
