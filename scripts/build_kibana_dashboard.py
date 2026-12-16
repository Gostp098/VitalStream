"""Génère kibana/dashboards/vitalstream.ndjson : le dashboard d'aide à la décision.

    .venv/Scripts/python scripts/build_kibana_dashboard.py      # écrit le NDJSON (versionné)
    .venv/Scripts/python scripts/import_kibana_dashboard.py     # l'importe dans Kibana

Règles appliquées :
  - un panneau = une question ; le titre du panneau EST la question ;
  - lecture en Z : KPI (ligne 1), tendances (2-3), constantes (4), détail (5) ;
  - couleurs : rouge = critique, orange = avertissement, bleu/gris = neutre,
    une couleur fixe par service partout ;
  - pas de camembert ; barres triées, séries temporelles, heatmap, tableaux ;
  - contrôles de filtre service / gravité / patient / métrique en haut ;
  - période par défaut : dernières 24 h, rafraîchissement 30 s (données en UTC).

Les identifiants sont fixes (uuid5) : réimporter remplace les objets au lieu de les dupliquer.
"""
import json
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "kibana" / "dashboards" / "vitalstream.ndjson"
NS = uuid.UUID("6f1f3c52-1d5e-4c1a-9a43-7a0c6b1d2e01")

DV_ALERTS = "9e597656-6f9a-448d-9c39-22b41722bc30"   # alerts-*
DV_VITALS = "37d0e6d2-639d-4e6a-8339-fc8bac3a1f0f"   # vitals-agg-*
DASHBOARD_ID = "vitalstream-decision"

RED, ORANGE = "#C62828", "#EF8F00"   # couleurs fixes : critique, avertissement
# Heatmap : échelle de bleus (neutre), du plus clair au plus foncé, en % du maximum.
HEAT_STOPS = [("#E6EFF8", 0), ("#B5CDE8", 20), ("#7FA8D6", 40), ("#4A7FBF", 60), ("#1D4E89", 80)]
BLUE, GREY = "#6092C0", "#98A2B3"
WARD_COLORS = {  # une couleur neutre et fixe par service
    "cardiologie": "#6092C0", "reanimation": "#54B399", "urgences": "#9170B8",
    "pediatrie": "#98A2B3", "medecine_generale": "#1D4E89", "bloc_operatoire": "#B9A888",
}
LABELS = {
    "severity": {"CRITICAL": "Critique", "WARNING": "Avertissement"},
    "source": {"rule": "Seuil", "zscore": "Z-score"},
    "metric": {"heart_rate": "Fréquence cardiaque", "spo2": "SpO2", "temperature": "Température",
               "bp_sys": "TA systolique", "resp_rate": "Fréquence respiratoire"},
    "ward": {"cardiologie": "Cardiologie", "reanimation": "Réanimation", "urgences": "Urgences",
             "pediatrie": "Pédiatrie", "medecine_generale": "Médecine générale",
             "bloc_operatoire": "Bloc opératoire"},
}
# Seuils de config/thresholds.yaml (lignes de référence en pointillés).
THRESHOLDS = {
    "avg_heart_rate": [("Avertissement > 110", 110, ORANGE), ("Critique > 130", 130, RED)],
    "avg_spo2": [("Avertissement < 94", 94, ORANGE), ("Critique < 90", 90, RED)],
    "avg_temperature": [("Avertissement > 38", 38.0, ORANGE), ("Critique > 39,5", 39.5, RED)],
}


def uid(name):
    return str(uuid.uuid5(NS, name))


def color_mapping(colors):
    return {
        "assignments": [
            {"rule": {"type": "matchExactly", "values": [k]},
             "color": {"type": "colorCode", "colorCode": v}, "touched": True}
            for k, v in colors.items()],
        "specialAssignments": [{"rule": {"type": "other"}, "color": {"type": "colorCode", "colorCode": GREY},
                                "touched": True}],
        "paletteId": "eui_amsterdam_color_blind",
        "colorMode": {"type": "categorical"},
    }


SEVERITY_COLORS = color_mapping({"CRITICAL": RED, "WARNING": ORANGE})
SOURCE_COLORS = color_mapping({"rule": BLUE, "zscore": GREY})
WARD_COLOR_MAPPING = color_mapping(WARD_COLORS)


# ---------------------------------------------------------------- colonnes Lens
def col_count(label, kql=None, shift=None):
    c = {"label": label, "customLabel": True, "dataType": "number", "isBucketed": False,
         "operationType": "count", "scale": "ratio", "sourceField": "___records___",
         "params": {"emptyAsNull": False}}
    if kql:
        c["filter"] = {"query": kql, "language": "kuery"}
    if shift:
        c["timeShift"] = shift
    return c


def col_metric(op, field, label, fmt=None, **params):
    c = {"label": label, "customLabel": True, "dataType": "number", "isBucketed": False,
         "operationType": op, "scale": "ratio", "sourceField": field, "params": dict(params)}
    if fmt:
        c["params"]["format"] = fmt
    return c


def col_last(field, label, dtype="string"):
    return {"label": label, "customLabel": True, "dataType": dtype, "isBucketed": False,
            "operationType": "last_value", "scale": "ordinal" if dtype == "string" else "ratio",
            "sourceField": field, "params": {"sortField": "@timestamp", "showArrayValues": False}}


def col_terms(field, label, size, order_col=None, direction="desc"):
    order = {"type": "column", "columnId": order_col} if order_col else {"type": "alphabetical", "fallback": True}
    return {"label": label, "customLabel": True, "dataType": "string", "isBucketed": True,
            "operationType": "terms", "scale": "ordinal", "sourceField": field,
            "params": {"size": size, "orderBy": order, "orderDirection": direction if order_col else "asc",
                       "otherBucket": False, "missingBucket": False, "parentFormat": {"id": "terms"}}}


def col_date(label, interval="auto"):
    return {"label": label, "customLabel": True, "dataType": "date", "isBucketed": True,
            "operationType": "date_histogram", "scale": "interval", "sourceField": "@timestamp",
            "params": {"interval": interval, "includeEmptyRows": True, "dropPartials": False}}


def col_static(label, value):
    return {"label": label, "customLabel": True, "dataType": "number", "isBucketed": False,
            "isStaticValue": True, "operationType": "static_value", "scale": "ratio",
            "params": {"value": str(value)}, "references": []}


# ---------------------------------------------------------------- objets Lens
def lens(key, title, description, vis_type, dv, columns, visualization, query="", extra_layers=None):
    """columns : liste ordonnée (id, colonne) de la couche principale."""
    layer = uid(f"{key}:layer")
    vis = json.loads(json.dumps(visualization).replace("@LAYER@", layer))
    layers = {layer: {"columns": dict(columns), "columnOrder": [c for c, _ in columns],
                      "incompleteColumns": {}, "sampling": 1, "ignoreGlobalFilters": False}}
    refs = [{"type": "index-pattern", "id": dv, "name": f"indexpattern-datasource-layer-{layer}"}]
    for lid, cols in (extra_layers or {}).items():
        layers[lid] = {"columns": dict(cols), "columnOrder": [c for c, _ in cols],
                       "incompleteColumns": {}, "sampling": 1}
        refs.append({"type": "index-pattern", "id": dv, "name": f"indexpattern-datasource-layer-{lid}"})
    return {
        "type": "lens", "id": uid(key), "coreMigrationVersion": "8.8.0", "typeMigrationVersion": "8.9.0",
        "managed": False,
        "attributes": {
            "title": title, "description": description, "visualizationType": vis_type,
            "state": {"datasourceStates": {"formBased": {"layers": layers}},
                      "visualization": vis, "query": {"query": query, "language": "kuery"},
                      "filters": [], "internalReferences": [], "adHocDataViews": {}},
        },
        "references": refs,
    }


def metric(key, title, desc, main, secondary=None, color=None, prefix=None, dv=DV_ALERTS):
    cols = [(uid(f"{key}:m"), main)] + ([(uid(f"{key}:s"), secondary)] if secondary else [])
    vis = {"layerId": "@LAYER@", "layerType": "data", "metricAccessor": uid(f"{key}:m")}
    if secondary:
        vis["secondaryMetricAccessor"] = uid(f"{key}:s")
        vis["secondaryPrefix"] = prefix or ""
    if color:
        vis["color"] = color
    return lens(key, title, desc, "lnsMetric", dv, cols, vis)


def xy(key, title, desc, dv, columns, series, x, y, split=None, colors=None, y_title="", x_title="",
       legend=True, legend_pos="bottom", query="", ref_lines=None):
    layer_cfg = {"layerId": "@LAYER@", "layerType": "data", "seriesType": series,
                 "xAccessor": x, "accessors": [y]}
    if split:
        layer_cfg["splitAccessor"] = split
        layer_cfg["colorMapping"] = colors
    layers = [layer_cfg]
    extra = {}
    if ref_lines:
        rl = uid(f"{key}:refs")
        cols = [(uid(f"{key}:ref{i}"), col_static(lbl, val)) for i, (lbl, val, _) in enumerate(ref_lines)]
        extra[rl] = cols
        layers.append({"layerId": rl, "layerType": "referenceLine", "accessors": [c for c, _ in cols],
                       "yConfig": [{"forAccessor": uid(f"{key}:ref{i}"), "axisMode": "left", "color": color,
                                    "lineStyle": "dashed", "lineWidth": 2, "textVisibility": False,
                                    "iconPosition": "auto"}
                                   for i, (_, _, color) in enumerate(ref_lines)]})
    vis = {"preferredSeriesType": series, "layers": layers, "valueLabels": "hide",
           "fittingFunction": "Linear" if series == "line" else "None",
           "legend": {"isVisible": legend, "position": legend_pos, "showSingleSeries": False},
           "axisTitlesVisibilitySettings": {"x": bool(x_title), "yLeft": True, "yRight": False},
           "yTitle": y_title, "xTitle": x_title,
           "gridlinesVisibilitySettings": {"x": False, "yLeft": True, "yRight": False},
           "tickLabelsVisibilitySettings": {"x": True, "yLeft": True, "yRight": False}}
    if series == "line":
        vis["yLeftExtent"] = {"mode": "dataBounds"}   # constantes : axe ajusté aux valeurs, pas depuis 0
    return lens(key, title, desc, "lnsXY", dv, columns, vis, query=query, extra_layers=extra)


def build():
    objs = []

    # ---- data views : champ temporel @timestamp (UTC), libellés français (formatage seulement)
    def lookup(field):
        return {"id": "static_lookup", "params": {
            "lookupEntries": [{"key": k, "value": v} for k, v in LABELS[field].items()],
            "unknownKeyValue": None}}

    for dv, title, name, fields in (
            (DV_ALERTS, "alerts-*", "VitalStream Alerts", ("severity", "source", "metric", "ward")),
            (DV_VITALS, "vitals-agg-*", "VitalStream Vitals", ("ward",))):
        fmt = {f: lookup(f) for f in fields}
        if dv == DV_ALERTS:
            fmt["latency_ms"] = {"id": "duration", "params": {
                "inputFormat": "milliseconds", "outputFormat": "asSeconds", "outputPrecision": 1,
                "includeSpaceWithSuffix": True, "useShortSuffix": True}}
        objs.append({"type": "index-pattern", "id": dv, "coreMigrationVersion": "8.8.0",
                     "typeMigrationVersion": "8.0.0", "managed": False,
                     "attributes": {"title": title, "name": name, "timeFieldName": "@timestamp",
                                    "fieldFormatMap": json.dumps(fmt), "fields": "[]",
                                    "allowNoIndex": True},
                     "references": []})

    panels = []   # (objet, question, gridData)

    # ---- ligne 1 : KPI
    p = metric("kpi_critical", "Alertes critiques (24 h)", "Alertes CRITICAL sur la période ; en dessous, la période précédente de même durée.",
               col_count("Alertes critiques", 'severity : "CRITICAL"'),
               col_count("Période précédente", 'severity : "CRITICAL"', shift="previous"),
               color=RED, prefix="Période précédente :")
    panels.append((p, "Combien de cas graves maintenant ?", (0, 0, 12, 7)))
    p = metric("kpi_warning", "Avertissements (24 h)", "Alertes WARNING sur la période ; en dessous, la période précédente.",
               col_count("Avertissements", 'severity : "WARNING"'),
               col_count("Période précédente", 'severity : "WARNING"', shift="previous"),
               color=ORANGE, prefix="Période précédente :")
    panels.append((p, "Le volume d'avertissements est-il normal ?", (12, 0, 12, 7)))
    p = metric("kpi_patients", "Patients avec au moins 1 alerte critique", "Nombre de patients distincts ayant une alerte CRITICAL sur la période.",
               {**col_metric("unique_count", "patient_id", "Patients à voir en priorité"),
                "filter": {"query": 'severity : "CRITICAL"', "language": "kuery"}},
               color=RED)
    panels.append((p, "Combien de patients à voir en priorité ?", (24, 0, 12, 7)))
    p = metric("kpi_latency", "Latence de bout en bout (p95)", "95e centile de latency_ms (secondes) : de la mesure à la publication de l'alerte. Un rattrapage après panne (ex. 16/12) fait monter cette valeur sur 24 h.",
               # Pas de format de colonne : celui du champ (durée en secondes, data view) s'applique.
               col_metric("percentile", "latency_ms", "Latence p95 (s)", percentile=95),
               color=BLUE)
    panels.append((p, "Le pipeline suit-il le rythme ?", (36, 0, 12, 7)))

    # ---- ligne 2 : tendances
    k = "trend_severity"
    cx, cs, cy = uid(f"{k}:x"), uid(f"{k}:s"), uid(f"{k}:y")
    p = xy(k, "Alertes dans le temps par gravité", "Nombre d'alertes par tranche de 5 minutes.", DV_ALERTS,
           [(cx, col_date("Heure (UTC)", "5m")), (cs, col_terms("severity", "Gravité", 3)), (cy, col_count("Nombre d'alertes"))],
           "bar_stacked", cx, cy, cs, SEVERITY_COLORS, y_title="Alertes / 5 min", legend_pos="top")
    panels.append((p, "Y a-t-il un pic en cours ?", (0, 7, 28, 13)))

    k = "by_ward"
    cx, cs, cy = uid(f"{k}:x"), uid(f"{k}:s"), uid(f"{k}:y")
    p = xy(k, "Alertes par service", "Services triés par nombre total d'alertes, empilés par gravité.", DV_ALERTS,
           [(cx, col_terms("ward", "Service", 10, order_col=cy)), (cs, col_terms("severity", "Gravité", 3)),
            (cy, col_count("Nombre d'alertes"))],
           "bar_horizontal_stacked", cx, cy, cs, SEVERITY_COLORS, y_title="Nombre d'alertes", legend_pos="top")
    panels.append((p, "Quel service est le plus touché ?", (28, 7, 20, 13)))

    # ---- ligne 3 : concentration et cause
    k = "heatmap"
    cx, cy, cv = uid(f"{k}:x"), uid(f"{k}:y"), uid(f"{k}:v")
    vis = {"shape": "heatmap", "layerId": "@LAYER@", "layerType": "data",
           "xAccessor": cx, "yAccessor": cy, "valueAccessor": cv,
           "legend": {"isVisible": True, "position": "right", "type": "heatmap_legend"},
           "gridConfig": {"type": "heatmap_grid", "isCellLabelVisible": False,
                          "isYAxisLabelVisible": True, "isXAxisLabelVisible": True,
                          "isYAxisTitleVisible": False, "isXAxisTitleVisible": False},
           "palette": {"type": "palette", "name": "custom", "accessor": cv,
                       "params": {"name": "custom", "reverse": False, "rangeType": "percent",
                                  "rangeMin": 0, "rangeMax": 100, "continuity": "above",
                                  "progression": "fixed", "steps": 5,
                                  "stops": [{"color": c, "stop": s} for c, s in HEAT_STOPS[1:]] + [{"color": HEAT_STOPS[-1][0], "stop": 100}],
                                  "colorStops": [{"color": c, "stop": s} for c, s in HEAT_STOPS]}}}
    p = lens(k, "Heatmap service × heure", "Nombre d'alertes par service et par heure (UTC). Bleu = neutre : l'intensité indique le volume.",
             "lnsHeatmap", DV_ALERTS,
             [(cx, col_date("Heure (UTC)", "1h")), (cy, col_terms("ward", "Service", 10, order_col=cv)),
              (cv, col_count("Nombre d'alertes"))], vis)
    panels.append((p, "Quand et où les alertes se concentrent-elles ?", (0, 20, 28, 13)))

    k = "by_metric_source"
    cx, cs, cy = uid(f"{k}:x"), uid(f"{k}:s"), uid(f"{k}:y")
    p = xy(k, "Alertes par constante et méthode de détection", "Seuil = règle de config/thresholds.yaml ; Z-score = écart à la base du patient.", DV_ALERTS,
           [(cx, col_terms("metric", "Constante", 5, order_col=cy)), (cs, col_terms("source", "Méthode", 2)),
            (cy, col_count("Nombre d'alertes"))],
           "bar", cx, cy, cs, SOURCE_COLORS, y_title="Nombre d'alertes", legend_pos="top")
    panels.append((p, "Seuil ou Z-score : qu'est-ce qui déclenche ?", (28, 20, 20, 13)))

    # ---- ligne 4 : petits multiples des constantes (fenêtres 1 min)
    for i, (field, name, unit) in enumerate((("avg_heart_rate", "FC moyenne", "bpm"),
                                             ("avg_spo2", "SpO2 moyenne", "%"),
                                             ("avg_temperature", "Température moyenne", "°C"))):
        k = f"vitals_{field}"
        cx, cs, cy = uid(f"{k}:x"), uid(f"{k}:s"), uid(f"{k}:y")
        p = xy(k, f"{name} par service", f"Moyenne de {field} (fenêtres d'une minute). Pointillés : orange = seuil d'avertissement, rouge = seuil critique.", DV_VITALS,
               [(cx, col_date("Heure (UTC)")), (cs, col_terms("ward", "Service", 6)),
                (cy, col_metric("average", field, f"{name} ({unit})"))],
               "line", cx, cy, cs, WARD_COLOR_MAPPING, y_title=f"{name} ({unit})",
               legend=(i == 2), legend_pos="right", query='window_size : "1m"', ref_lines=THRESHOLDS[field])
        question = ("Les constantes dérivent-elles ? · " if i == 0 else "") + f"{name} ({unit})"
        panels.append((p, question, (16 * i, 33, 16, 11)))

    # ---- ligne 5 : détail
    k = "top_patients"
    cp, cw, cc, ct, cm, cv = (uid(f"{k}:{s}") for s in ("p", "w", "c", "t", "m", "v"))
    vis = {"layerId": "@LAYER@", "layerType": "data", "rowHeight": "single", "headerRowHeight": "single",
           "columns": [{"columnId": c, "isTransposed": False} for c in (cp, cw, cc, ct, cm, cv)],
           "sorting": {"columnId": cc, "direction": "desc"}}
    p = lens(k, "Top 10 patients à risque", "Trié par nombre d'alertes critiques puis total ; dernière alerte reçue.", "lnsDatatable", DV_ALERTS,
             [(cp, col_terms("patient_id", "Patient", 10, order_col=cc)),
              (cw, col_last("ward", "Service")),
              (cc, col_count("Alertes critiques", 'severity : "CRITICAL"')),
              (ct, col_count("Alertes (toutes)")),
              (cm, col_last("metric", "Dernière constante en alerte")),
              (cv, col_last("value", "Dernière valeur", "number"))], vis)
    panels.append((p, "Qui examiner en premier ?", (0, 44, 24, 17)))

    search_id = uid("search_last_critical")
    objs.append({
        "type": "search", "id": search_id, "coreMigrationVersion": "8.8.0", "managed": False,
        "attributes": {
            "title": "Dernières alertes critiques",
            "description": "Alertes CRITICAL, les plus récentes en premier.",
            "columns": ["patient_id", "ward", "metric", "value", "source", "latency_ms"],
            "sort": [["@timestamp", "desc"]], "grid": {}, "hideChart": True,
            "isTextBasedQuery": False, "timeRestore": False,
            "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({
                "query": {"query": 'severity : "CRITICAL"', "language": "kuery"}, "filter": [],
                "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index"})}},
        "references": [{"name": "kibanaSavedObjectMeta.searchSourceJSON.index", "type": "index-pattern", "id": DV_ALERTS}],
    })

    # ---- dashboard
    panel_json, refs = [], []
    for obj, question, (x, y, w, h) in panels:
        objs.append(obj)
        pid = uid(f"panel:{obj['id']}")
        panel_json.append({"type": "lens", "panelIndex": pid, "gridData": {"x": x, "y": y, "w": w, "h": h, "i": pid},
                           "panelRefName": f"panel_{pid}", "embeddableConfig": {"title": question, "enhancements": {}}})
        refs.append({"name": f"{pid}:panel_{pid}", "type": "lens", "id": obj["id"]})
    pid = uid("panel:search")
    panel_json.append({"type": "search", "panelIndex": pid, "gridData": {"x": 24, "y": 44, "w": 24, "h": 17, "i": pid},
                       "panelRefName": f"panel_{pid}", "embeddableConfig": {"title": "Que s'est-il passé à l'instant ?", "enhancements": {}}})
    refs.append({"name": f"{pid}:panel_{pid}", "type": "search", "id": search_id})

    controls = {}
    for order, (field, title) in enumerate((("ward", "Service"), ("severity", "Gravité"),
                                            ("patient_id", "Patient"), ("metric", "Métrique"))):
        cid = uid(f"control:{field}")
        controls[cid] = {"order": order, "width": "medium", "grow": True, "type": "optionsListControl",
                         "explicitInput": {"id": cid, "dataViewId": DV_ALERTS, "fieldName": field, "title": title,
                                           "searchTechnique": "prefix", "selectedOptions": [],
                                           "sort": {"by": "_count", "direction": "desc"}}}
        refs.append({"name": f"controlGroup_{cid}:optionsListDataView", "type": "index-pattern", "id": DV_ALERTS})

    objs.append({
        "type": "dashboard", "id": DASHBOARD_ID, "coreMigrationVersion": "8.8.0", "typeMigrationVersion": "10.2.0",
        "managed": False,
        "attributes": {
            "title": "VitalStream · Aide à la décision",
            "description": "Lecture en Z : KPI, tendances, constantes, détail. Rouge = critique, orange = avertissement, bleu/gris = neutre. Heures en UTC.",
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
            "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"}, "filter": []})},
        },
        "references": refs,
    })

    OUT.parent.mkdir(parents=True, exist_ok=True)
    with OUT.open("w", encoding="utf-8", newline="\n") as fh:
        for o in objs:
            fh.write(json.dumps(o, ensure_ascii=False, sort_keys=True) + "\n")
    print(f"{OUT.relative_to(ROOT)} : {len(objs)} objets ({len(panels) + 1} panneaux, {len(controls)} contrôles)")


if __name__ == "__main__":
    build()
