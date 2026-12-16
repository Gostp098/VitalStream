from __future__ import annotations

import hashlib
import os
import secrets
from datetime import datetime, timedelta, timezone
from enum import StrEnum
from typing import Any

from bson import ObjectId
from fastapi import Depends, FastAPI, HTTPException, Request, Response, status
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, EmailStr, Field
from pymongo import MongoClient
from pymongo.errors import DuplicateKeyError
from pwdlib import PasswordHash


class Role(StrEnum):
    ADMIN = "admin"
    CHIEF_PHYSICIAN = "chief_physician"
    OPERATING_ROOM_LEAD = "operating_room_lead"
    PHYSICIAN = "physician"
    NURSE = "nurse"


ROLES = {role.value for role in Role}
SESSION_COOKIE = "vitalstream_session"
SESSION_HOURS = 8
password_hash = PasswordHash.recommended()
mongo = MongoClient(os.getenv("MONGO_URI", "mongodb://localhost:27017"), serverSelectionTimeoutMS=3000)
db = mongo[os.getenv("MONGO_DB", "vitalstream")]
users = db.users
sessions = db.sessions
patients = db.patients
alerts = db.alerts
vitals = db.vitals_agg
departments = db.departments
ALLOWED_ORIGINS = [x.strip() for x in os.getenv("CORS_ORIGINS", "http://localhost:4200,http://127.0.0.1:4200").split(",") if x.strip()]

app = FastAPI(title="VitalStream API", version="1.0.0")
app.add_middleware(CORSMiddleware, allow_origins=ALLOWED_ORIGINS, allow_credentials=True, allow_methods=["GET", "POST", "PATCH", "OPTIONS"], allow_headers=["Content-Type", "X-Requested-With"])


@app.middleware("http")
async def protect_cookie_mutations(request: Request, call_next):
    if request.method in {"POST", "PATCH", "DELETE"}:
        origin = request.headers.get("origin")
        if origin and origin not in ALLOWED_ORIGINS:
            return Response(status_code=403, content="Origin not allowed")
        if request.url.path not in {"/auth/login", "/auth/register"} and request.headers.get("x-requested-with") != "XMLHttpRequest":
            return Response(status_code=403, content="Missing CSRF header")
    return await call_next(request)


class RegisterIn(BaseModel):
    email: EmailStr
    password: str = Field(min_length=12, max_length=128)
    full_name: str = Field(min_length=2, max_length=120)


class LoginIn(BaseModel):
    email: EmailStr
    password: str


class UserCreate(BaseModel):
    email: EmailStr
    password: str = Field(min_length=12, max_length=128)
    full_name: str = Field(min_length=2, max_length=120)
    role: str
    departments: list[str] = Field(default_factory=list)
    patient_ids: list[str] = Field(default_factory=list)
    active: bool = True


class UserPatch(BaseModel):
    full_name: str | None = Field(default=None, min_length=2, max_length=120)
    role: str | None = None
    departments: list[str] | None = None
    patient_ids: list[str] | None = None
    active: bool | None = None


def public_user(user: dict[str, Any]) -> dict[str, Any]:
    return {"id": str(user["_id"]), "email": user["email"], "full_name": user["full_name"], "role": user["role"], "departments": user.get("departments", []), "patient_ids": user.get("patient_ids", []), "active": user["active"], "created_at": user["created_at"].isoformat()}


def session_digest(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def scoped_filter(user: dict[str, Any], patient_field: str = "patient_id", ward_field: str = "ward") -> dict[str, Any]:
    # Medical leadership may supervise hospital-wide clinical indicators.
    # Only admin receives unrestricted access to account-management APIs.
    if user["role"] in {Role.ADMIN, Role.CHIEF_PHYSICIAN}:
        return {}
    scope: list[dict[str, Any]] = []
    assigned = user.get("patient_ids", [])
    departments = user.get("departments", [])
    if assigned:
        scope.append({patient_field: {"$in": assigned}})
    if departments:
        scope.append({ward_field: {"$in": departments}})
    if not scope:
        # Empty scope must never mean unrestricted access.
        return {patient_field: {"$in": []}}
    # Patient and department assignments are cumulative restrictions.
    return scope[0] if len(scope) == 1 else {"$and": scope}


def current_user(request: Request) -> dict[str, Any]:
    token = request.cookies.get(SESSION_COOKIE)
    if not token:
        raise HTTPException(status_code=401, detail="Authentication required")
    session = sessions.find_one({"token_hash": session_digest(token), "expires_at": {"$gt": datetime.now(timezone.utc)}})
    if not session:
        raise HTTPException(status_code=401, detail="Session expired")
    user = users.find_one({"_id": session["user_id"]})
    if not user or not user.get("active", False):
        raise HTTPException(status_code=403, detail="Account inactive")
    return user


def require_roles(*allowed: Role):
    allowed_values = {r.value for r in allowed}

    def dependency(user: dict[str, Any] = Depends(current_user)) -> dict[str, Any]:
        if user["role"] not in allowed_values:
            raise HTTPException(status_code=403, detail="Insufficient permissions")
        return user

    return dependency


@app.on_event("startup")
def startup() -> None:
    mongo.admin.command("ping")
    users.create_index("email", unique=True)
    sessions.create_index("expires_at", expireAfterSeconds=0)
    sessions.create_index("token_hash", unique=True)
    departments.create_index("name", unique=True)
    admin_email = os.getenv("BOOTSTRAP_ADMIN_EMAIL", "").strip().lower()
    admin_password = os.getenv("BOOTSTRAP_ADMIN_PASSWORD", "")
    if admin_email and admin_password and not users.find_one({"role": Role.ADMIN}):
        users.insert_one({"email": admin_email, "full_name": "Administrateur VitalStream", "password_hash": password_hash.hash(admin_password), "role": Role.ADMIN, "departments": [], "patient_ids": [], "active": True, "created_at": datetime.now(timezone.utc)})


@app.get("/health")
def health():
    mongo.admin.command("ping")
    return {"status": "ok", "database": "connected"}


@app.post("/auth/register", status_code=status.HTTP_201_CREATED)
def register(body: RegisterIn):
    email = str(body.email).lower()
    record = {"email": email, "full_name": body.full_name.strip(), "password_hash": password_hash.hash(body.password), "role": Role.PHYSICIAN, "departments": [], "patient_ids": [], "active": False, "created_at": datetime.now(timezone.utc)}
    try:
        result = users.insert_one(record)
    except DuplicateKeyError as exc:
        raise HTTPException(status_code=409, detail="Email already registered") from exc
    record["_id"] = result.inserted_id
    return {"user": public_user(record), "message": "Account created; administrator approval required"}


def create_session(user: dict[str, Any], response: Response) -> None:
    token = secrets.token_urlsafe(48)
    expires = datetime.now(timezone.utc) + timedelta(hours=SESSION_HOURS)
    sessions.insert_one({"token_hash": session_digest(token), "user_id": user["_id"], "expires_at": expires, "created_at": datetime.now(timezone.utc)})
    response.set_cookie(SESSION_COOKIE, token, httponly=True, secure=os.getenv("COOKIE_SECURE", "false").lower() == "true", samesite="lax", max_age=SESSION_HOURS * 3600, path="/")


@app.post("/auth/login")
def login(body: LoginIn, response: Response):
    user = users.find_one({"email": str(body.email).lower()})
    if not user or not password_hash.verify(body.password, user["password_hash"]):
        raise HTTPException(status_code=401, detail="Invalid email or password")
    if not user.get("active", False):
        raise HTTPException(status_code=403, detail="Account pending approval or disabled")
    create_session(user, response)
    return {"user": public_user(user)}


@app.get("/auth/me")
def me(user: dict[str, Any] = Depends(current_user)):
    return public_user(user)


@app.post("/auth/logout", status_code=204)
def logout(request: Request, user: dict[str, Any] = Depends(current_user)):
    token = request.cookies.get(SESSION_COOKIE)
    if token:
        sessions.delete_one({"token_hash": session_digest(token)})
    response = Response(status_code=204)
    response.delete_cookie(SESSION_COOKIE, path="/")
    return response


@app.get("/users")
def list_users(_: dict[str, Any] = Depends(require_roles(Role.ADMIN))):
    return [public_user(u) for u in users.find().sort("created_at", -1)]


@app.post("/users", status_code=201)
def add_user(body: UserCreate, _: dict[str, Any] = Depends(require_roles(Role.ADMIN))):
    if body.role not in ROLES:
        raise HTTPException(status_code=422, detail="Unknown role")
    record = {"email": str(body.email).lower(), "full_name": body.full_name.strip(), "password_hash": password_hash.hash(body.password), "role": body.role, "departments": body.departments, "patient_ids": body.patient_ids, "active": body.active, "created_at": datetime.now(timezone.utc)}
    try:
        result = users.insert_one(record)
    except DuplicateKeyError as exc:
        raise HTTPException(status_code=409, detail="Email already registered") from exc
    record["_id"] = result.inserted_id
    return public_user(record)


@app.patch("/users/{user_id}")
def edit_user(user_id: str, body: UserPatch, _: dict[str, Any] = Depends(require_roles(Role.ADMIN))):
    if not ObjectId.is_valid(user_id):
        raise HTTPException(status_code=404, detail="User not found")
    changes = body.model_dump(exclude_unset=True)
    if "role" in changes and changes["role"] not in ROLES:
        raise HTTPException(status_code=422, detail="Unknown role")
    result = users.find_one_and_update({"_id": ObjectId(user_id)}, {"$set": changes}, return_document=True)
    if not result:
        raise HTTPException(status_code=404, detail="User not found")
    # Permission changes take effect immediately for every existing session.
    if "role" in changes or "departments" in changes or "patient_ids" in changes:
        sessions.delete_many({"user_id": result["_id"]})
    if changes.get("active") is False:
        sessions.delete_many({"user_id": result["_id"]})
    return public_user(result)


@app.get("/departments")
def list_departments(_: dict[str, Any] = Depends(require_roles(Role.ADMIN))):
    return list(departments.find({}, {"_id": 0}).sort("name", 1))


@app.post("/departments", status_code=201)
def add_department(body: dict[str, str], _: dict[str, Any] = Depends(require_roles(Role.ADMIN))):
    name = body.get("name", "").strip().lower()
    if not name or len(name) > 80:
        raise HTTPException(status_code=422, detail="Department name must contain 1 to 80 characters")
    try:
        departments.insert_one({"name": name, "created_at": datetime.now(timezone.utc)})
    except DuplicateKeyError as exc:
        raise HTTPException(status_code=409, detail="Department already exists") from exc
    return {"name": name}


@app.get("/patients")
def list_patients(user: dict[str, Any] = Depends(current_user), limit: int = 200):
    if not user.get("active"):
        raise HTTPException(status_code=403, detail="Account pending approval")
    query = scoped_filter(user, "patient_id", "ward")
    docs = list(patients.find(query, {"_id": 0}).limit(max(1, min(limit, 500))))
    ids = [d["patient_id"] for d in docs]
    latest = list(vitals.aggregate([{"$match": {"patient_id": {"$in": ids}}}, {"$sort": {"window_start": -1}}, {"$group": {"_id": "$patient_id", "measurement": {"$first": "$$ROOT"}}}])) if ids else []
    by_patient = {x["_id"]: x["measurement"] for x in latest}
    for patient in docs:
        sample = by_patient.get(patient["patient_id"], {})
        patient["latest_vitals"] = {k: sample.get(k) for k in ("avg_heart_rate", "avg_spo2", "avg_temperature", "avg_bp_sys", "window_start")}
    return docs


@app.get("/dashboard/overview")
def dashboard_overview(user: dict[str, Any] = Depends(current_user)):
    scope = scoped_filter(user)
    patient_count = patients.count_documents(scoped_filter(user, "patient_id", "ward"))
    alert_filter = {**scope, "status": {"$ne": "closed"}}
    open_count = alerts.count_documents(alert_filter)
    critical_count = alerts.count_documents({**scope, "severity": "CRITICAL", "status": {"$ne": "closed"}})
    recent = list(alerts.find(scope, {"_id": 0}).sort("ts", -1).limit(5))
    return {"role": user["role"], "departments": user.get("departments", []), "patients": patient_count, "open_alerts": open_count, "critical_alerts": critical_count, "recent_alerts": recent}


@app.get("/dashboard/alerts")
def dashboard_alerts(user: dict[str, Any] = Depends(current_user), limit: int = 200):
    docs = alerts.find(scoped_filter(user), {"_id": 0}).sort("ts", -1).limit(max(1, min(limit, 500)))
    return list(docs)


@app.get("/dashboard/vitals")
def dashboard_vitals(user: dict[str, Any] = Depends(current_user), limit: int = 500):
    docs = vitals.find(scoped_filter(user), {"_id": 0}).sort("window_start", -1).limit(max(1, min(limit, 1000)))
    return list(docs)


# Synthèse, alertes paginées, dossier patient et santé du pipeline (calculs côté serveur,
# périmètre RBAC). Importé en fin de module : insights.py réutilise current_user et scoped_filter.
from .insights import router as insights_router  # noqa: E402

app.include_router(insights_router)
