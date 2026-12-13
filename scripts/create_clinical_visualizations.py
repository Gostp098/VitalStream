import requests
from urllib.parse import quote

URL = "http://127.0.0.1:5601"
HEADERS = {"kbn-xsrf": "true", "Content-Type": "application/json"}

VISUALIZATIONS = [
    ("Heart Rate Evolution", "avg_heart_rate", "Average heart rate (bpm)"),
    ("SpO2 Monitoring", "avg_spo2", "Average SpO2 (%)"),
    ("Temperature Monitoring", "avg_temperature", "Average temperature (°C)"),
    ("Blood Pressure Monitoring", "avg_bp_sys", "Average systolic pressure (mmHg)")
]


def find_visualization(title):
    response = requests.get(
        f"{URL}/api/saved_objects/_find",
        headers=HEADERS,
        params={
            "type": "lens",
            "search": title,
            "search_fields": "title",
            "per_page": 100
        },
        timeout=30
    )
    response.raise_for_status()
    matches = [
        item for item in response.json()["saved_objects"]
        if item["attributes"].get("title") == title
    ]
    if len(matches) != 1:
        raise RuntimeError(
            f"Expected one existing Lens visualization named {title!r}; "
            f"found {len(matches)}"
        )
    return matches[0]


for title, field, metric_label in VISUALIZATIONS:
    saved = find_visualization(title)
    attributes = saved["attributes"]
    metric_columns = []

    for layer in attributes["state"]["datasourceStates"]["formBased"]["layers"].values():
        for column in layer.get("columns", {}).values():
            if column.get("operationType") == "average":
                metric_columns.append(column)

    if len(metric_columns) != 1:
        raise RuntimeError(
            f"Expected one average metric in {title!r}; found {len(metric_columns)}"
        )

    metric_columns[0]["sourceField"] = field
    metric_columns[0]["label"] = metric_label

    response = requests.post(
        f"{URL}/api/saved_objects/lens/{quote(saved['id'], safe='')}?overwrite=true",
        headers=HEADERS,
        json={"attributes": attributes, "references": saved["references"]},
        timeout=30
    )
    response.raise_for_status()
    print(f"UPDATED: {title} -> {field} ({saved['id']})")
