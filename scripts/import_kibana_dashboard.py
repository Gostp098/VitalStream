"""Importe kibana/dashboards/vitalstream.ndjson dans Kibana (idempotent).

    .venv/Scripts/python scripts/import_kibana_dashboard.py [--kibana http://localhost:5601]

- importe les objets avec overwrite (mêmes identifiants : aucun doublon) ;
- règle courier:ignoreFilterIfFieldNotInIndex = true : un filtre « gravité » ou
  « métrique » (champs absents de vitals-agg-*) ne vide pas les courbes de constantes ;
- affiche l'URL du dashboard.
"""
import argparse
import json
import sys
from pathlib import Path

import requests

sys.stdout.reconfigure(encoding="utf-8")
ROOT = Path(__file__).resolve().parents[1]
NDJSON = ROOT / "kibana" / "dashboards" / "vitalstream.ndjson"
DASHBOARD_ID = "vitalstream-decision"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--kibana", default="http://localhost:5601")
    base = ap.parse_args().kibana.rstrip("/")
    headers = {"kbn-xsrf": "true"}

    with NDJSON.open("rb") as fh:
        r = requests.post(f"{base}/api/saved_objects/_import?overwrite=true", headers=headers,
                          files={"file": (NDJSON.name, fh, "application/ndjson")}, timeout=60)
    r.raise_for_status()
    result = r.json()
    print(f"import : success={result['success']} objets={result['successCount']}")
    for err in result.get("errors", []):
        print(f"  ❌ {err['type']} {err['id']} : {json.dumps(err['error'], ensure_ascii=False)}")

    r = requests.post(f"{base}/api/kibana/settings", headers=headers, timeout=30,
                      json={"changes": {"courier:ignoreFilterIfFieldNotInIndex": True}})
    r.raise_for_status()
    print("réglage courier:ignoreFilterIfFieldNotInIndex = true")
    print(f"dashboard : {base}/app/dashboards#/view/{DASHBOARD_ID}")
    sys.exit(0 if result["success"] else 1)


if __name__ == "__main__":
    main()
