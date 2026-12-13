import requests
import uuid
import sys

URL = "http://127.0.0.1:5601"
HEADERS = {"kbn-xsrf": "true", "Content-Type": "application/json"}
DATA_VIEW = "9e597656-6f9a-448d-9c39-22b41722bc30"

def create_visualization():
    vid = str(uuid.uuid4())
    layer = str(uuid.uuid4())
    bucket = str(uuid.uuid4())
    metric = str(uuid.uuid4())

    payload = {
        "attributes": {
            "title": "Alerts by Severity",
            "description": "Distribution of alerts by severity",
            "visualizationType": "lnsPie",
            "state": {
                "visualization": {
                    "shape": "donut",
                    "layers": [{
                        "layerId": layer,
                        "primaryGroups": [bucket],
                        "metrics": [metric],
                        "numberDisplay": "percent",
                        "categoryDisplay": "default",
                        "legendDisplay": "default",
                        "nestedLegend": False,
                        "allowMultipleMetrics": False
                    }]
                },
                "query": {"query": "", "language": "kuery"},
                "filters": [],
                "datasourceStates": {
                    "formBased": {
                        "layers": {
                            layer: {
                                "columns": {
                                    bucket: {
                                        "label": "Severity",
                                        "dataType": "string",
                                        "operationType": "terms",
                                        "sourceField": "severity.keyword",
                                        "isBucketed": True,
                                        "scale": "ordinal",
                                        "params": {
                                            "size": 5,
                                            "orderBy": {"type": "alphabetical", "fallback": True},
                                            "orderDirection": "desc",
                                            "otherBucket": True,
                                            "missingBucket": False
                                        }
                                    },
                                    metric: {
                                        "label": "Alert count",
                                        "dataType": "number",
                                        "operationType": "count",
                                        "sourceField": "___records___",
                                        "isBucketed": False,
                                        "scale": "ratio",
                                        "params": {"emptyAsNull": True}
                                    }
                                },
                                "columnOrder": [bucket, metric],
                                "sampling": 1,
                                "ignoreGlobalFilters": False,
                                "incompleteColumns": {}
                            }
                        }
                    },
                    "indexpattern": {"layers": {}},
                    "textBased": {"layers": {}}
                },
                "internalReferences": [],
                "adHocDataViews": {}
            }
        },
        "references": [{
            "type": "index-pattern",
            "id": DATA_VIEW,
            "name": f"indexpattern-datasource-layer-{layer}"
        }]
    }

    r = requests.post(
        f"{URL}/api/saved_objects/lens/{vid}",
        headers=HEADERS,
        json=payload,
        timeout=30
    )

    if r.status_code not in (200, 201):
        print("ERREUR:", r.status_code, r.text)
        return

    print("VISUALISATION CREEE :", vid)
    print("Titre : Alerts by Severity")
    print(f"Ouvrir : {URL}/app/lens#/edit/{vid}")

if __name__ == "__main__":
    try:
        create_visualization()
    except requests.RequestException as e:
        print("Erreur API :", e)
        sys.exit(1)
