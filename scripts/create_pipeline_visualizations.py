import requests, uuid, copy, re

URL = "http://127.0.0.1:5601"
H = {"kbn-xsrf": "true", "Content-Type": "application/json"}

ALERTS_VIEW = "9e597656-6f9a-448d-9c39-22b41722bc30"
XY_TEMPLATE = "2488369f-4424-43d3-89ae-b8eb8d41178c"
PIE_TEMPLATE = "1503c4e5-8dfe-4f34-bc02-6be44726ce17"

def get_object(oid):
    r = requests.get(f"{URL}/api/saved_objects/lens/{oid}", headers=H)
    r.raise_for_status()
    return r.json()

def clone(template, title, field_map, data_view=ALERTS_VIEW, count_mode=False):
    obj = {
        "attributes": copy.deepcopy(template["attributes"]),
        "references": copy.deepcopy(template["references"])
    }

    ids = set(re.findall(
        r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}",
        str(obj)
    ))
    replacements = {x: str(uuid.uuid4()) for x in ids}

    def replace_ids(v):
        if isinstance(v, dict):
            return {k: replace_ids(x) for k, x in v.items()}
        if isinstance(v, list):
            return [replace_ids(x) for x in v]
        if isinstance(v, str):
            for old, new in replacements.items():
                v = v.replace(old, new)
        return v

    obj = replace_ids(obj)
    obj["attributes"]["title"] = title
    obj["attributes"]["description"] = "VitalStream pipeline observability"

    for ref in obj["references"]:
        if ref["type"] == "index-pattern":
            ref["id"] = data_view

    def modify(v):
        if isinstance(v, dict):
            for k, x in list(v.items()):
                if k == "sourceField" and x in field_map:
                    v[k] = field_map[x]
                elif count_mode and k == "operationType" and x == "average":
                    v[k] = "count"
                elif count_mode and k == "sourceField" and x == "___records___":
                    v[k] = "___records___"
                elif count_mode and k == "label" and x == "Heart Rate":
                    v[k] = "Alert Count"
                else:
                    modify(x)
        elif isinstance(v, list):
            for x in v:
                modify(x)

    modify(obj["attributes"]["state"])

    new_id = str(uuid.uuid4())
    r = requests.post(
        f"{URL}/api/saved_objects/lens/{new_id}",
        headers=H, json=obj, timeout=30
    )

    if r.status_code in (200, 201):
        print("CREATED:", title)
        print(f"{URL}/app/lens#/edit/{new_id}")
    else:
        print("ERROR:", title, r.status_code, r.text)

xy = get_object(XY_TEMPLATE)
pie = get_object(PIE_TEMPLATE)

clone(
    xy, "Alert Volume Over Time",
    {"window_end": "@timestamp", "hr_avg": "___records___"},
    count_mode=True
)

clone(
    xy, "Processing Latency",
    {"window_end": "@timestamp", "hr_avg": "latency_ms"}
)

clone(
    pie, "Alert Status Distribution",
    {"severity.keyword": "status.keyword"}
)

clone(
    pie, "Alerts by Metric",
    {"severity.keyword": "metric.keyword"}
)
