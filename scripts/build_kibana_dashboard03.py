"""Reconstruit en place le dashboard « 03 - Clinical Risk Intelligence » (même id, même titre).

    .venv/Scripts/python scripts/build_kibana_dashboard03.py   # écrit kibana/dashboards/03-clinical-risk.ndjson
    bash scripts/import_kibana.sh                              # l'importe (_import?overwrite=true)

Règles : un panneau = une question (titre = question) ; aucun donut ni camembert ;
CRITICAL = #C62828, WARNING = #EF8F00, le reste en bleu/gris ; lecture de haut en bas :
chiffres clés -> tendance -> où -> qui. Aucun filtre enregistré dans le dashboard.
Réutilise les briques Lens de build_kibana_dashboard.py (mêmes couleurs, mêmes data views).
"""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from build_kibana_dashboard import (  # noqa: E402
    BLUE, DV_ALERTS, GREY, HEAT_STOPS, ORANGE, RED, SEVERITY_COLORS, color_mapping, col_count,
    col_date, col_last, col_metric, col_terms, lens, metric, uid, xy)

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "kibana" / "dashboards" / "03-clinical-risk.ndjson"
DASHBOARD_ID = "d8ffafc4-1d23-405e-aed2-0cb3eb498c79"
TITLE = "03 - Clinical Risk Intelligence"
SOURCE_COLORS = color_mapping({"rule": BLUE, "zscore": GREY})
CRIT = 'severity : "CRITICAL"'
WARN = 'severity : "WARNING"'


def k(name):
    return f"d03:{name}"


def critical_share():
    """Metric formule : part des alertes critiques ; bleu sous 20 %, rouge au-delà."""
    key = k("kpi_share")
    f = uid(f"{key}:m")
    x0, x1, x2 = f"{f}X0", f"{f}X1", f"{f}X2"
    formula = f"count(kql='{CRIT}') / count()"
    cols = [
        (f, {"label": "Part d'alertes critiques", "customLabel": True, "dataType": "number", "isBucketed": False,
             "operationType": "formula", "scale": "ratio", "references": [x2],
             "params": {"formula": formula, "isFormulaBroken": False,
                        "format": {"id": "percent", "params": {"decimals": 1}}}}),
        (x0, {**col_count("Part d'alertes critiques", CRIT), "customLabel": True}),
        (x1, {**col_count("Part d'alertes critiques"), "customLabel": True}),
        (x2, {"label": "Part d'alertes critiques", "customLabel": True, "dataType": "number", "isBucketed": False,
              "operationType": "math", "scale": "ratio", "references": [x0, x1],
              "params": {"tinymathAst": {"type": "function", "name": "divide", "args": [x0, x1],
                                         "location": {"min": 0, "max": len(formula)}, "text": formula}}}),
    ]
    vis = {"layerId": "@LAYER@", "layerType": "data", "metricAccessor": f,
           "palette": {"type": "palette", "name": "custom", "params": {
               "name": "custom", "reverse": False, "rangeType": "number", "rangeMin": 0, "rangeMax": 1,
               "progression": "fixed", "continuity": "above", "maxSteps": 5,
               "stops": [{"color": BLUE, "stop": 0.2}, {"color": RED, "stop": 1}],
               "colorStops": [{"color": BLUE, "stop": 0}, {"color": RED, "stop": 0.2}]}}}
    return lens(key, "Part des alertes critiques", "Alertes CRITICAL / toutes les alertes. Bleu sous 20 %, rouge au-delà.",
                "lnsMetric", DV_ALERTS, cols, vis)


def build():
    objs, panels = [], []

    # ---- ligne 1 : chiffres clés
    panels.append((metric(k("kpi_critical"), "Alertes critiques", "Nombre d'alertes CRITICAL ; en dessous, la période précédente de même durée.",
                          col_count("Alertes critiques", CRIT),
                          col_count("Période précédente", CRIT, shift="previous"), color=RED, prefix="Période précédente :"),
                   "Combien d'alertes critiques ?", (0, 0, 12, 7)))
    panels.append((metric(k("kpi_warning"), "Avertissements", "Nombre d'alertes WARNING sur la période.",
                          col_count("Avertissements", WARN), color=ORANGE),
                   "Combien d'avertissements ?", (12, 0, 12, 7)))
    panels.append((metric(k("kpi_patients"), "Patients à examiner", "Patients distincts ayant au moins une alerte CRITICAL.",
                          {**col_metric("unique_count", "patient_id", "Patients avec ≥ 1 alerte critique"),
                           "filter": {"query": CRIT, "language": "kuery"}}, color=RED),
                   "Combien de patients à examiner ?", (24, 0, 12, 7)))
    panels.append((critical_share(), "Quelle part des alertes est critique ?", (36, 0, 12, 7)))

    # ---- ligne 2 : tendance
    key = k("trend")
    cx, cs, cy = uid(f"{key}:x"), uid(f"{key}:s"), uid(f"{key}:y")
    panels.append((xy(key, "Alertes par tranche de 5 min, par gravité", "Barres empilées : rouge = critique, orange = avertissement.", DV_ALERTS,
                      [(cx, col_date("Heure (UTC)", "5m")), (cs, col_terms("severity", "Gravité", 3)), (cy, col_count("Nombre d'alertes"))],
                      "bar_stacked", cx, cy, cs, SEVERITY_COLORS, y_title="Alertes / 5 min", x_title="Heure (UTC)", legend_pos="top"),
                   "Les alertes augmentent-elles ?", (0, 7, 48, 12)))

    # ---- ligne 3 : où
    key = k("by_ward")
    cx, cs, cy = uid(f"{key}:x"), uid(f"{key}:s"), uid(f"{key}:y")
    panels.append((xy(key, "Alertes par service", "Services triés par nombre total d'alertes, empilés par gravité.", DV_ALERTS,
                      [(cx, col_terms("ward", "Service", 10, order_col=cy)), (cs, col_terms("severity", "Gravité", 3)),
                       (cy, col_count("Nombre d'alertes"))],
                      "bar_horizontal_stacked", cx, cy, cs, SEVERITY_COLORS, y_title="Nombre d'alertes", legend_pos="top"),
                   "Quel service a le plus d'alertes ?", (0, 19, 24, 13)))
    key = k("by_metric")
    cx, cs, cy = uid(f"{key}:x"), uid(f"{key}:s"), uid(f"{key}:y")
    panels.append((xy(key, "Alertes par constante et méthode", "Constantes triées par nombre d'alertes, découpées par méthode : seuil (bleu) ou Z-score (gris).", DV_ALERTS,
                      [(cx, col_terms("metric", "Constante", 5, order_col=cy)), (cs, col_terms("source", "Méthode", 2)),
                       (cy, col_count("Nombre d'alertes"))],
                      "bar_horizontal_stacked", cx, cy, cs, SOURCE_COLORS, y_title="Nombre d'alertes", legend_pos="top"),
                   "Quelle constante déclenche le plus ?", (24, 19, 24, 13)))

    # ---- ligne 4 : quand et où
    key = k("heatmap")
    cx, cy, cv = uid(f"{key}:x"), uid(f"{key}:y"), uid(f"{key}:v")
    vis = {"shape": "heatmap", "layerId": "@LAYER@", "layerType": "data",
           "xAccessor": cx, "yAccessor": cy, "valueAccessor": cv,
           "legend": {"isVisible": True, "position": "right", "type": "heatmap_legend"},
           "gridConfig": {"type": "heatmap_grid", "isCellLabelVisible": False, "isYAxisLabelVisible": True,
                          "isXAxisLabelVisible": True, "isYAxisTitleVisible": False, "isXAxisTitleVisible": False},
           "palette": {"type": "palette", "name": "custom", "accessor": cv,
                       "params": {"name": "custom", "reverse": False, "rangeType": "percent", "rangeMin": 0, "rangeMax": 100,
                                  "continuity": "above", "progression": "fixed", "steps": 5,
                                  "stops": [{"color": c, "stop": s} for c, s in HEAT_STOPS[1:]] + [{"color": HEAT_STOPS[-1][0], "stop": 100}],
                                  "colorStops": [{"color": c, "stop": s} for c, s in HEAT_STOPS]}}}
    panels.append((lens(key, "Alertes par service et par heure", "Lignes : services ; colonnes : heures (UTC) ; plus le bleu est foncé, plus il y a d'alertes.",
                        "lnsHeatmap", DV_ALERTS,
                        [(cx, col_date("Heure (UTC)", "1h")), (cy, col_terms("ward", "Service", 10, order_col=cv)),
                         (cv, col_count("Nombre d'alertes"))], vis),
                   "Quand et où se concentrent les alertes ?", (0, 32, 48, 13)))

    # ---- ligne 5 : qui
    key = k("top_patients")
    cp, cw, cc, cwn, cl, cv = (uid(f"{key}:{s}") for s in ("p", "w", "c", "wn", "l", "v"))
    last_ts = {"label": "Dernière alerte", "customLabel": True, "dataType": "date", "isBucketed": False,
               "operationType": "max", "scale": "ratio", "sourceField": "@timestamp", "params": {"emptyAsNull": True}}
    vis = {"layerId": "@LAYER@", "layerType": "data", "rowHeight": "single", "headerRowHeight": "single",
           # Largeurs fixes (px) : la date de dernière alerte reste lisible dans une demi-largeur.
           "columns": [{"columnId": c, "isTransposed": False, "width": w}
                       for c, w in ((cp, 75), (cw, 135), (cc, 95), (cwn, 125), (cl, 190), (cv, 120))],
           "sorting": {"columnId": cc, "direction": "desc"}}
    panels.append((lens(key, "Patients à examiner en premier", "Top 10 trié par nombre d'alertes critiques (puis avertissements à l'affichage).",
                        "lnsDatatable", DV_ALERTS,
                        [(cp, col_terms("patient_id", "Patient", 10, order_col=cc)),
                         (cw, col_last("ward", "Service")),
                         (cc, col_count("Critiques", CRIT)),
                         (cwn, col_count("Avertissements", WARN)),
                         (cl, last_ts),
                         (cv, col_last("value", "Dernière valeur", "number"))], vis),
                   "Quels patients examiner en premier ?", (0, 45, 24, 17)))

    search_id = uid(k("search_critical"))
    objs.append({
        "type": "search", "id": search_id, "coreMigrationVersion": "8.8.0", "managed": False,
        "attributes": {
            "title": "03 · Dernières alertes critiques",
            "description": "Alertes CRITICAL, les plus récentes en premier.",
            "columns": ["patient_id", "ward", "metric", "value", "source"],
            "sort": [["@timestamp", "desc"]], "grid": {}, "hideChart": True,
            "isTextBasedQuery": False, "timeRestore": False,
            "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({
                "query": {"query": CRIT, "language": "kuery"}, "filter": [],
                "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index"})}},
        "references": [{"name": "kibanaSavedObjectMeta.searchSourceJSON.index", "type": "index-pattern", "id": DV_ALERTS}],
    })

    panel_json, refs = [], []
    for obj, question, (x, y, w, h) in panels:
        objs.append(obj)
        pid = uid(f"d03:panel:{obj['id']}")
        panel_json.append({"type": "lens", "panelIndex": pid, "gridData": {"x": x, "y": y, "w": w, "h": h, "i": pid},
                           "panelRefName": f"panel_{pid}", "embeddableConfig": {"title": question, "enhancements": {}}})
        refs.append({"name": f"{pid}:panel_{pid}", "type": "lens", "id": obj["id"]})
    pid = uid("d03:panel:search")
    panel_json.append({"type": "search", "panelIndex": pid, "gridData": {"x": 24, "y": 45, "w": 24, "h": 17, "i": pid},
                       "panelRefName": f"panel_{pid}", "embeddableConfig": {"title": "Quelles sont les dernières alertes critiques ?", "enhancements": {}}})
    refs.append({"name": f"{pid}:panel_{pid}", "type": "search", "id": search_id})

    controls = {}
    for order, (field, title) in enumerate((("ward", "Service"), ("severity", "Gravité"),
                                            ("metric", "Métrique"), ("source", "Méthode de détection"))):
        cid = uid(f"d03:control:{field}")
        controls[cid] = {"order": order, "width": "medium", "grow": True, "type": "optionsListControl",
                         "explicitInput": {"id": cid, "dataViewId": DV_ALERTS, "fieldName": field, "title": title,
                                           "searchTechnique": "prefix", "selectedOptions": [],
                                           "sort": {"by": "_count", "direction": "desc"}}}
        refs.append({"name": f"controlGroup_{cid}:optionsListDataView", "type": "index-pattern", "id": DV_ALERTS})

    objs.append({
        "type": "dashboard", "id": DASHBOARD_ID, "coreMigrationVersion": "8.8.0", "typeMigrationVersion": "10.2.0",
        "managed": False,
        "attributes": {
            "title": TITLE,
            "description": "Chiffres clés -> tendance -> où -> qui. Rouge = critique, orange = avertissement, bleu/gris = neutre. Heures en UTC.",
            "timeRestore": True, "timeFrom": "now-24h", "timeTo": "now",
            "refreshInterval": {"pause": False, "value": 30000},
            "panelsJSON": json.dumps(panel_json),
            "optionsJSON": json.dumps({"useMargins": True, "syncColors": False, "syncCursor": True,
                                       "syncTooltips": True, "hidePanelTitles": False}),
            "controlGroupInput": {
                "controlStyle": "oneLine", "chainingSystem": "HIERARCHICAL", "showApplySelections": False,
                "panelsJSON": json.dumps(controls),
                "ignoreParentSettingsJSON": json.dumps({"ignoreFilters": False, "ignoreQuery": False,
                                                        "ignoreTimerange": False, "ignoreValidations": False})},
            # Aucun filtre enregistré (l'ancien « metric: heart_rate » n'en fait pas partie).
            "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"}, "filter": []})},
        },
        "references": refs,
    })

    OUT.parent.mkdir(parents=True, exist_ok=True)
    with OUT.open("w", encoding="utf-8", newline="\n") as fh:
        for o in objs:
            fh.write(json.dumps(o, ensure_ascii=False, sort_keys=True) + "\n")
    print(f"{OUT.relative_to(ROOT)} : {len(objs)} objets ({len(panel_json)} panneaux, {len(controls)} contrôles)")


if __name__ == "__main__":
    build()
