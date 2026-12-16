"""Améliore le dashboard Kibana « 01 - Hospital Command Center » pour une démo en direct.

    .venv/Scripts/python scripts/improve_dashboard01.py [--kibana http://localhost:5601]

Idempotent (peut être relancé) :
  - désactive la télémétrie Kibana, donc le bandeau « Help us improve the Elastic Stack » ;
  - donut « Alerts by Severity » : légende visible, nombre d'alertes sur chaque part,
    CRITICAL en rouge et WARNING en orange (objet partagé avec le dashboard 03) ;
  - KPI : titre « Total des alertes (1h) » ;
  - nouvelle courbe « Évolution des alertes par sévérité » ;
  - rafraîchissement automatique toutes les 10 s, période : dernière heure.
"""
import argparse
import copy
import json
import sys

import requests

sys.stdout.reconfigure(encoding="utf-8")

DASHBOARD_ID = "57cd83eb-a0c0-47b0-ba83-e3054b3a3446"
DONUT_ID = "1503c4e5-8dfe-4f34-bc02-6be44726ce17"
TREND_ID = "b7c1d2e3-0a01-4c5e-9f10-a1e2f3d40001"      # courbe créée par ce script
DATA_VIEW_ID = "9e597656-6f9a-448d-9c39-22b41722bc30"  # alerts-*
TREND_LAYER = "b7c1d2e3-0a01-4c5e-9f10-a1e2f3d4a001"
COL_TIME, COL_SEV, COL_COUNT = (f"b7c1d2e3-0a01-4c5e-9f10-a1e2f3d4c00{i}" for i in (1, 2, 3))
TREND_PANEL = "b7c1d2e3-0a01-4c5e-9f10-a1e2f3d4p001"

RED, ORANGE = "#BD271E", "#F5A700"
REFRESH_MS = 10_000

SEVERITY_COLORS = {
    "assignments": [
        {"rule": {"type": "matchExactly", "values": ["CRITICAL"]},
         "color": {"type": "colorCode", "colorCode": RED}, "touched": True},
        {"rule": {"type": "matchExactly", "values": ["WARNING"]},
         "color": {"type": "colorCode", "colorCode": ORANGE}, "touched": True},
    ],
    "specialAssignments": [
        {"rule": {"type": "other"}, "color": {"type": "loop"}, "touched": False}],
    "paletteId": "eui_amsterdam_color_blind",
    "colorMode": {"type": "categorical"},
}


def severity_terms(label="Sévérité"):
    return {
        "label": label, "customLabel": True, "dataType": "string", "isBucketed": True,
        "operationType": "terms", "scale": "ordinal", "sourceField": "severity.keyword",
        "params": {"size": 5, "orderBy": {"type": "alphabetical", "fallback": True},
                   "orderDirection": "asc", "otherBucket": True, "missingBucket": False},
    }


COUNT_COL = {"label": "Nombre d'alertes", "customLabel": True, "dataType": "number",
             "isBucketed": False, "operationType": "count", "scale": "ratio",
             "sourceField": "___records___", "params": {"emptyAsNull": False}}


class Kibana:
    def __init__(self, base):
        self.base = base.rstrip("/")
        self.s = requests.Session()
        self.s.headers.update({"kbn-xsrf": "true", "Content-Type": "application/json"})

    def get(self, typ, oid):
        r = self.s.get(f"{self.base}/api/saved_objects/{typ}/{oid}", timeout=30)
        return r.json() if r.status_code == 200 else None

    def put_whole(self, typ, oid, attributes, references):
        # POST ?overwrite=true remplace l'objet ; PUT fusionnerait les attributs
        # (des couches Lens obsolètes resteraient).
        r = self.s.post(f"{self.base}/api/saved_objects/{typ}/{oid}?overwrite=true",
                        data=json.dumps({"attributes": attributes, "references": references}),
                        timeout=30)
        r.raise_for_status()


def disable_telemetry_banner(kb):
    # Kibana 8.15 : route interne (l'ancienne /api/telemetry/v2/optIn renvoie 404).
    r = kb.s.post(f"{kb.base}/internal/telemetry/optIn", data=json.dumps({"enabled": False}),
                  headers={"elastic-api-version": "2", "x-elastic-internal-origin": "kibana"},
                  timeout=30)
    r.raise_for_status()
    # Avis « Help us improve the Elastic Stack » marqué comme vu (bouton Dismiss).
    r = kb.s.put(f"{kb.base}/internal/telemetry/userHasSeenNotice",
                 headers={"elastic-api-version": "2", "x-elastic-internal-origin": "kibana"},
                 timeout=30)
    r.raise_for_status()
    cfg = kb.s.get(f"{kb.base}/api/telemetry/v2/config", timeout=30).json()
    print(f"télémétrie : optIn={cfg['optIn']}, bandeau={cfg['telemetryNotifyUserAboutOptInDefault']}")


def improve_donut(kb):
    obj = kb.get("lens", DONUT_ID)
    attrs = obj["attributes"]
    state = attrs["state"]
    layer_id, layer = next(iter(state["datasourceStates"]["formBased"]["layers"].items()))
    for col in layer["columns"].values():
        if col["operationType"] == "terms":
            col.update(label="Sévérité", customLabel=True)
            col["params"].update(orderBy={"type": "alphabetical", "fallback": True},
                                 orderDirection="asc")
        elif col["operationType"] == "count":
            col.update(label="Nombre d'alertes", customLabel=True)
    vis = state["visualization"]["layers"][0]
    # Kibana 8.15 n'affiche des valeurs dans la légende que pour le « waffle » (legendStats
    # est ignoré pour pie/donut) : les nombres d'alertes sont donc écrits sur les parts,
    # la légende garde catégories et couleurs, le pourcentage reste dans l'infobulle.
    vis.update(legendDisplay="show", numberDisplay="value", categoryDisplay="default",
               legendMaxLines=1, truncateLegend=False, legendSize="large",
               colorMapping=copy.deepcopy(SEVERITY_COLORS))
    for stale in ("palette", "showValuesInLegend", "legendStats"):
        vis.pop(stale, None)
    state["visualization"]["legendPosition"] = "right"
    kb.put_whole("lens", DONUT_ID, attrs, obj["references"])
    print(f"donut « {attrs['title']} » : nombre d'alertes sur les parts, CRITICAL rouge, WARNING orange")


def create_trend(kb):
    attrs = {
        "title": "Évolution des alertes par sévérité",
        "description": "Nombre d'alertes par intervalle de temps, CRITICAL en rouge.",
        "visualizationType": "lnsXY",
        "state": {
            "datasourceStates": {"formBased": {"layers": {TREND_LAYER: {
                "columnOrder": [COL_SEV, COL_TIME, COL_COUNT],
                "columns": {
                    COL_TIME: {"label": "Temps", "customLabel": True, "dataType": "date",
                               "isBucketed": True, "operationType": "date_histogram",
                               "scale": "interval", "sourceField": "@timestamp",
                               "params": {"interval": "auto", "includeEmptyRows": True,
                                          "dropPartials": False}},
                    COL_SEV: severity_terms(),
                    COL_COUNT: COUNT_COL,
                },
                "incompleteColumns": {}, "sampling": 1, "ignoreGlobalFilters": False,
            }}}},
            "visualization": {
                "preferredSeriesType": "line",
                "legend": {"isVisible": True, "position": "bottom", "showSingleSeries": True},
                "valueLabels": "hide",
                "fittingFunction": "Zero",
                "curveType": "LINEAR",
                "yTitle": "Nombre d'alertes",
                "axisTitlesVisibilitySettings": {"x": False, "yLeft": True, "yRight": True},
                "layers": [{
                    "layerId": TREND_LAYER, "layerType": "data", "seriesType": "line",
                    "xAccessor": COL_TIME, "splitAccessor": COL_SEV,
                    "accessors": [COL_COUNT],
                    "colorMapping": copy.deepcopy(SEVERITY_COLORS),
                }],
            },
            "query": {"query": "", "language": "kuery"},
            "filters": [], "internalReferences": [], "adHocDataViews": {},
        },
    }
    refs = [{"type": "index-pattern", "id": DATA_VIEW_ID,
             "name": f"indexpattern-datasource-layer-{TREND_LAYER}"}]
    kb.put_whole("lens", TREND_ID, attrs, refs)
    print(f"courbe « {attrs['title']} » créée ou mise à jour")


def update_dashboard(kb):
    obj = kb.get("dashboard", DASHBOARD_ID)
    attrs, refs = obj["attributes"], obj["references"]
    panels = json.loads(attrs["panelsJSON"])
    out = []
    for p in panels:
        if p["panelIndex"] == TREND_PANEL:
            continue
        if p.get("type") == "lens" and "attributes" in p.get("embeddableConfig", {}):
            # KPI intégré au dashboard (by value)
            cfg = p["embeddableConfig"]
            cfg["title"] = "Total des alertes (1h)"
            cfg["hidePanelTitles"] = False
            st = cfg["attributes"]["state"]
            for layer in st["datasourceStates"]["formBased"]["layers"].values():
                for col in layer["columns"].values():
                    if col["operationType"] == "count":
                        col.update(label="Alertes reçues", customLabel=True)
            # Total toutes sévérités confondues : couleur neutre (le rouge est réservé à CRITICAL).
            st["visualization"].pop("color", None)
            p["gridData"].update(x=0, y=0, w=14, h=14)
        elif p.get("panelRefName") and "09dbd343" in p["panelIndex"]:
            p["gridData"].update(x=14, y=0, w=34, h=14)
        out.append(p)
    out.append({"type": "lens", "panelIndex": TREND_PANEL,
                "gridData": {"x": 0, "y": 14, "w": 48, "h": 15, "i": TREND_PANEL},
                "panelRefName": f"panel_{TREND_PANEL}", "embeddableConfig": {"enhancements": {}}})
    refs = [r for r in refs if r["name"] != f"{TREND_PANEL}:panel_{TREND_PANEL}"]
    refs.append({"type": "lens", "id": TREND_ID, "name": f"{TREND_PANEL}:panel_{TREND_PANEL}"})
    attrs["panelsJSON"] = json.dumps(out)
    attrs.update(timeRestore=True, timeFrom="now-1h", timeTo="now",
                 refreshInterval={"pause": False, "value": REFRESH_MS})
    kb.put_whole("dashboard", DASHBOARD_ID, attrs, refs)
    print(f"dashboard : {len(out)} panneaux, période dernière heure, rafraîchissement {REFRESH_MS // 1000} s")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--kibana", default="http://localhost:5601")
    kb = Kibana(ap.parse_args().kibana)
    disable_telemetry_banner(kb)
    improve_donut(kb)
    create_trend(kb)
    update_dashboard(kb)


if __name__ == "__main__":
    main()
