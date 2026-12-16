"""Validation RBAC réelle de l'API VitalStream, rôle par rôle, contre la vérité MongoDB.

Crée (ou réaligne) des comptes de test e2e.*@vitalstream.demo via l'API admin, se connecte
avec chacun, puis vérifie que chaque route renvoie exactement le périmètre attendu :
la vérité est calculée en Python à partir des collections MongoDB, indépendamment des
filtres du backend. Teste aussi les cas limites (session, CSRF, origine, injection, limites).

Usage :
  .venv/Scripts/python -I scripts/rbac_check.py --out benchmarks/results/rbac.json
Variables (.env) : VITALSTREAM_ADMIN_EMAIL, VITALSTREAM_ADMIN_PASSWORD, VITALSTREAM_E2E_PASSWORD.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

import requests
from pymongo import MongoClient

ROOT = Path(__file__).resolve().parents[1]
API = os.getenv("API_URL", "http://localhost:8000")
PROXY_API = os.getenv("PROXY_API_URL", "http://localhost:4300/api")
MONGO = os.getenv("MONGO_URI", "mongodb://localhost:27018")
CSRF = {"X-Requested-With": "XMLHttpRequest"}
ORIGIN = {"Origin": "http://localhost:4200"}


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


def main() -> int:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    ap = argparse.ArgumentParser()
    ap.add_argument("--out")
    args = ap.parse_args()
    env = load_env()
    pwd = env["VITALSTREAM_E2E_PASSWORD"]
    db = MongoClient(MONGO)["vitalstream"]
    results: dict = {"accounts": {}, "checks": []}

    def check(name: str, ok: bool, evidence=None):
        results["checks"].append({"name": name, "ok": bool(ok), "evidence": evidence})
        print(f"[{'OK ' if ok else 'KO '}] {name}" + (f" : {json.dumps(evidence, ensure_ascii=False, default=str)[:240]}" if evidence is not None else ""), flush=True)

    # --- Vérité terrain ---------------------------------------------------------------
    patients = list(db.patients.find({}, {"_id": 0, "patient_id": 1, "ward": 1}))
    alerts = list(db.alerts.find({}, {"_id": 0, "patient_id": 1, "ward": 1, "status": 1, "severity": 1}))
    # Deux patients avec alertes : un en cardiologie, un en réanimation.
    with_alerts = {a["patient_id"] for a in alerts}
    p_cardio = next(p["patient_id"] for p in patients if p["ward"] == "cardiologie" and p["patient_id"] in with_alerts)
    p_rea = next(p["patient_id"] for p in patients if p["ward"] == "reanimation" and p["patient_id"] in with_alerts)

    accounts = {
        "admin": None,
        "chef_medical": {"role": "chief_physician", "departments": ["cardiologie"], "patient_ids": []},
        "chef_bloc": {"role": "operating_room_lead", "departments": ["bloc_operatoire"], "patient_ids": []},
        "medecin_patients": {"role": "physician", "departments": [], "patient_ids": [p_cardio, p_rea]},
        "medecin_service_et_patients": {"role": "physician", "departments": ["cardiologie"], "patient_ids": [p_cardio, p_rea]},
        "infirmier": {"role": "nurse", "departments": ["urgences", "pediatrie"], "patient_ids": []},
        "infirmier_sans_perimetre": {"role": "nurse", "departments": [], "patient_ids": []},
        "medecin_inactif": {"role": "physician", "departments": ["cardiologie"], "patient_ids": [], "active": False},
    }

    def in_scope(spec, rec) -> bool:
        if spec is None or spec["role"] == "chief_physician":
            return True
        ids, deps = spec["patient_ids"], spec["departments"]
        if not ids and not deps:
            return False
        return (not ids or rec["patient_id"] in ids) and (not deps or rec["ward"] in deps)

    # --- Comptes ----------------------------------------------------------------------
    admin = requests.Session()
    admin.headers.update({**CSRF, **ORIGIN})
    r = admin.post(f"{API}/auth/login", json={"email": env["VITALSTREAM_ADMIN_EMAIL"], "password": env["VITALSTREAM_ADMIN_PASSWORD"]}, timeout=10)
    r.raise_for_status()
    cookie = r.headers.get("set-cookie", "")
    check("Cookie de session HttpOnly, SameSite=Lax, 8 h", "HttpOnly" in cookie and "SameSite=lax" in cookie and "Max-Age=28800" in cookie,
          {"set-cookie": cookie.split("=", 1)[0] + "=<jeton>; " + "; ".join(cookie.split("; ")[1:])})

    for dep in ["cardiologie", "reanimation", "urgences", "pediatrie", "medecine_generale", "bloc_operatoire"]:
        admin.post(f"{API}/departments", json={"name": dep}, timeout=10)
    existing = {u["email"]: u for u in admin.get(f"{API}/users", timeout=10).json()}
    ids = {}
    for name, spec in accounts.items():
        if spec is None:
            continue
        email = f"e2e.{name}@vitalstream.demo"
        body = {"full_name": f"E2E {name}", "role": spec["role"], "departments": spec["departments"],
                "patient_ids": spec["patient_ids"], "active": spec.get("active", True)}
        if email in existing:
            r = admin.patch(f"{API}/users/{existing[email]['id']}", json=body, timeout=10)
        else:
            r = admin.post(f"{API}/users", json={**body, "email": email, "password": pwd}, timeout=10)
        r.raise_for_status()
        ids[name] = r.json()["id"]
        results["accounts"][name] = {"email": email, **{k: body[k] for k in ("role", "departments", "patient_ids", "active")}}

    # --- Vérification de chaque rôle ----------------------------------------------------
    sessions = {"admin": admin}
    for name, spec in accounts.items():
        if name == "admin":
            s = admin
        else:
            s = requests.Session()
            s.headers.update({**CSRF, **ORIGIN})
            r = s.post(f"{API}/auth/login", json={"email": f"e2e.{name}@vitalstream.demo", "password": pwd}, timeout=10)
            if spec.get("active", True) is False:
                check(f"{name} : connexion refusée (compte inactif)", r.status_code == 403, {"status": r.status_code, "detail": r.json().get("detail")})
                continue
            if not r.ok:
                check(f"{name} : connexion", False, {"status": r.status_code})
                continue
            sessions[name] = s

        exp_patients = [p for p in patients if in_scope(spec, p)]
        exp_alerts = [a for a in alerts if in_scope(spec, a)]
        exp_open = sum(a.get("status") != "closed" for a in exp_alerts)
        exp_crit = sum(a.get("status") != "closed" and a.get("severity") == "CRITICAL" for a in exp_alerts)

        got_p = s.get(f"{API}/patients", params={"limit": 500}, timeout=20).json()
        got_a = s.get(f"{API}/dashboard/alerts", params={"limit": 500}, timeout=20).json()
        got_v = s.get(f"{API}/dashboard/vitals", params={"limit": 1000}, timeout=20).json()
        ov = s.get(f"{API}/dashboard/overview", timeout=20).json()

        leaks = {
            "patients": [p["patient_id"] for p in got_p if not in_scope(spec, p)][:5],
            "alertes": [a["patient_id"] for a in got_a if not in_scope(spec, a)][:5],
            "agregats": [v["patient_id"] for v in got_v if not in_scope(spec, v)][:5],
            "alertes_recentes": [a["patient_id"] for a in ov.get("recent_alerts", []) if not in_scope(spec, a)][:5],
        }
        counts = {
            "patients (api/attendu)": f"{ov.get('patients')}/{len(exp_patients)}",
            "alertes_ouvertes": f"{ov.get('open_alerts')}/{exp_open}",
            "critiques": f"{ov.get('critical_alerts')}/{exp_crit}",
            "liste_patients": f"{len(got_p)}/{min(len(exp_patients), 500)}",
            "liste_alertes": f"{len(got_a)}/{min(len(exp_alerts), 500)}",
            "agregats_servis": len(got_v),
            "services_vus": sorted({p['ward'] for p in got_p}),
        }
        exact = (ov.get("patients") == len(exp_patients) and ov.get("open_alerts") == exp_open
                 and ov.get("critical_alerts") == exp_crit and len(got_p) == min(len(exp_patients), 500)
                 and len(got_a) == min(len(exp_alerts), 500))
        check(f"{name} : aucune fuite hors périmètre", not any(leaks.values()), leaks if any(leaks.values()) else None)
        check(f"{name} : comptes exacts vs MongoDB", exact, counts)
        results["accounts"].setdefault(name, {"role": "admin"})["observe"] = counts

        is_admin = spec is None
        codes = {
            "GET /users": s.get(f"{API}/users", timeout=10).status_code,
            "GET /departments": s.get(f"{API}/departments", timeout=10).status_code,
            "POST /users": s.post(f"{API}/users", json={"email": f"e2e.x.{name}@vitalstream.demo", "password": "x" * 12, "full_name": "xx", "role": "admin"}, timeout=10).status_code if not is_admin else "non testé (créerait un compte)",
            "PATCH /users/<soi> role=admin": s.patch(f"{API}/users/{ids.get(name, '000000000000000000000000')}", json={"role": "admin"}, timeout=10).status_code if not is_admin else "non testé",
        }
        ok_admin = all(c in (200, 201) or isinstance(c, str) for c in codes.values()) if is_admin else all(c == 403 or isinstance(c, str) for c in codes.values())
        check(f"{name} : routes d'administration {'autorisées' if is_admin else 'refusées (403)'}", ok_admin, codes)

    # --- Cas limites ---------------------------------------------------------------------
    anon = requests.Session()
    codes = {p: anon.get(f"{API}{p}", timeout=10).status_code for p in ["/patients", "/dashboard/overview", "/dashboard/alerts", "/dashboard/vitals", "/users", "/auth/me"]}
    check("Sans cookie : 401 sur toutes les routes de données", all(c == 401 for c in codes.values()), codes)

    forged = requests.Session()
    forged.cookies.set("vitalstream_session", "jeton-invente-0123456789")
    check("Cookie forgé : 401", forged.get(f"{API}/dashboard/alerts", timeout=10).status_code == 401)

    nurse = sessions.get("infirmier")
    if nurse:
        r = nurse.get(f"{API}/dashboard/alerts", params={"ward": "reanimation", "patient_id": p_rea, "limit": 500}, timeout=10).json()
        check("Paramètres ajoutés (?ward=reanimation&patient_id=…) ignorés", all(a["ward"] in ("urgences", "pediatrie") for a in r), {"n": len(r), "services": sorted({a['ward'] for a in r})})
        n_big = len(nurse.get(f"{API}/dashboard/alerts", params={"limit": 100000}, timeout=10).json())
        n_neg = len(nurse.get(f"{API}/dashboard/alerts", params={"limit": -5}, timeout=10).json())
        n_vit = len(nurse.get(f"{API}/dashboard/vitals", params={"limit": 100000}, timeout=10).json())
        check("limit borné (alertes ≤ 500, agrégats ≤ 1000, négatif -> 1)", n_big <= 500 and n_neg <= 1 and n_vit <= 1000, {"limit=100000": n_big, "limit=-5": n_neg, "vitals limit=100000": n_vit})
        r = requests.post(f"{API}/auth/logout", cookies=nurse.cookies, headers=ORIGIN, timeout=10)
        check("POST sans en-tête CSRF : 403", r.status_code == 403, {"status": r.status_code, "body": r.text[:40]})
        r = nurse.post(f"{API}/auth/logout", headers={"Origin": "http://evil.example"}, timeout=10)
        check("POST depuis une origine étrangère : 403", r.status_code == 403, {"status": r.status_code})
        stolen = dict(nurse.cookies)
        nurse.post(f"{API}/auth/logout", timeout=10)
        r = requests.get(f"{API}/dashboard/alerts", cookies=stolen, timeout=10)
        check("Cookie réutilisé après déconnexion : 401", r.status_code == 401, {"status": r.status_code})

    phys = sessions.get("medecin_patients")
    if phys:
        before = phys.get(f"{API}/auth/me", timeout=10).status_code
        spec = accounts["medecin_patients"]
        admin.patch(f"{API}/users/{ids['medecin_patients']}", json={"patient_ids": [p_cardio]}, timeout=10)
        after = phys.get(f"{API}/auth/me", timeout=10).status_code
        admin.patch(f"{API}/users/{ids['medecin_patients']}", json={"patient_ids": spec["patient_ids"]}, timeout=10)
        check("Changement de périmètre par l'admin : session révoquée", before == 200 and after == 401, {"avant": before, "apres": after})

    r = requests.post(f"{API}/auth/login", json={"email": {"$ne": None}, "password": {"$ne": None}}, timeout=10)
    check("Injection NoSQL au login : 422", r.status_code == 422, {"status": r.status_code})
    r = requests.post(f"{API}/auth/login", json={"email": env["VITALSTREAM_ADMIN_EMAIL"], "password": "mauvais-mot-de-passe"}, timeout=10)
    check("Mauvais mot de passe : 401 générique", r.status_code == 401 and r.json().get("detail") == "Invalid email or password", {"status": r.status_code, "detail": r.json().get("detail")})
    r = requests.post(f"{API}/auth/login", json={"email": "inconnu@vitalstream.demo", "password": "x"}, timeout=10)
    check("Compte inconnu : même réponse (pas d'énumération)", r.status_code == 401 and r.json().get("detail") == "Invalid email or password", {"status": r.status_code})

    reg = requests.post(f"{API}/auth/register", json={"email": "e2e.inscription@vitalstream.demo", "password": pwd, "full_name": "E2E inscription"}, timeout=10)
    login_reg = requests.post(f"{API}/auth/login", json={"email": "e2e.inscription@vitalstream.demo", "password": pwd}, timeout=10)
    reg_user = db.users.find_one({"email": "e2e.inscription@vitalstream.demo"}, {"role": 1, "active": 1, "departments": 1, "patient_ids": 1, "_id": 0})
    check("Inscription publique : médecin inactif sans périmètre, connexion 403",
          reg.status_code in (201, 409) and login_reg.status_code == 403 and reg_user == {"role": "physician", "active": False, "departments": [], "patient_ids": []},
          {"inscription": reg.status_code, "connexion": login_reg.status_code, "compte": reg_user})
    r = requests.post(f"{API}/auth/register", json={"email": "e2e.court@vitalstream.demo", "password": "court", "full_name": "E2E"}, timeout=10)
    check("Mot de passe < 12 caractères refusé : 422", r.status_code == 422, {"status": r.status_code})

    pre = requests.options(f"{API}/dashboard/alerts", headers={"Origin": "http://evil.example", "Access-Control-Request-Method": "GET"}, timeout=10)
    check("CORS : origine étrangère non autorisée", "access-control-allow-origin" not in {k.lower() for k in pre.headers}, {"status": pre.status_code})

    via = requests.Session()
    via.headers.update(CSRF)
    r = via.post(f"{PROXY_API}/auth/login", json={"email": "e2e.infirmier@vitalstream.demo", "password": pwd}, timeout=10)
    wards = sorted({a["ward"] for a in via.get(f"{PROXY_API}/dashboard/alerts", params={"limit": 500}, timeout=10).json()}) if r.ok else None
    check("Via le proxy nginx (4300/api) : même périmètre infirmier", r.ok and set(wards or []) <= {"urgences", "pediatrie"}, {"login": r.status_code, "services": wards})

    docs = requests.get(f"{API}/openapi.json", timeout=10).status_code
    results["observations"] = {"openapi_public": docs == 200}

    ok = sum(c["ok"] for c in results["checks"])
    results["summary"] = {"ok": ok, "total": len(results["checks"])}
    print(f"{ok}/{len(results['checks'])} contrôles OK")
    if args.out:
        Path(args.out).write_text(json.dumps(results, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    return 0 if ok == len(results["checks"]) else 1


if __name__ == "__main__":
    raise SystemExit(main())
