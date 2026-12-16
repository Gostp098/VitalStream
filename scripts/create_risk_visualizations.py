import requests, uuid, copy, re

URL = "http://127.0.0.1:5601"
HEADERS = {"kbn-xsrf": "true", "Content-Type": "application/json"}
TEMPLATE_ID = "1503c4e5-8dfe-4f34-bc02-6be44726ce17"

r = requests.get(f"{URL}/api/saved_objects/lens/{TEMPLATE_ID}", headers=HEADERS)
r.raise_for_status()
template = r.json()

items = [
    ("Alerts by Metric", "metric.keyword", "Metric", 5),
    ("Alerts by Ward", "ward.keyword", "Ward", 10),
    ("Top Patients by Alerts", "patient_id.keyword", "Patient", 10)
]

for title, field, label, size in items:
    obj = copy.deepcopy({
        "attributes": template["attributes"],
        "references": template["references"]
    })

    # Générer de nouveaux identifiants pour chaque visualisation
    ids = set(re.findall(
        r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}",
        str(obj)
    ))
    # Les data views référencés gardent leur identifiant ; tous les autres UUID
    # (couches, colonnes) sont renouvelés, y compris quand ils servent de clés :
    # Lens indexe ses couches et colonnes par UUID (sinon visualisation vide).
    keep = {r["id"] for r in obj["references"]}
    replacements = {old: str(uuid.uuid4()) for old in ids - keep}

    def rename(text):
        for old, new in replacements.items():
            text = text.replace(old, new)
        return text

    def update(value):
        if isinstance(value, dict):
            return {rename(k): update(v) for k, v in value.items()}
        if isinstance(value, list):
            return [update(v) for v in value]
        if isinstance(value, str):
            return rename(value)
        return value

    obj = update(obj)
    obj["attributes"]["title"] = title
    obj["attributes"]["description"] = "Clinical risk intelligence - " + label

    def update_fields(value):
        if isinstance(value, dict):
            for k, v in value.items():
                if k == "sourceField" and v == "severity.keyword":
                    value[k] = field
                elif k == "label" and v == "Severity":
                    value[k] = label
                elif k == "size" and isinstance(v, int) and v == 5:
                    value[k] = size
                else:
                    update_fields(v)
        elif isinstance(value, list):
            for v in value:
                update_fields(v)

    update_fields(obj["attributes"]["state"])

    new_id = str(uuid.uuid4())
    response = requests.post(
        f"{URL}/api/saved_objects/lens/{new_id}",
        headers=HEADERS,
        json=obj,
        timeout=30
    )

    if response.status_code in (200, 201):
        print("CREATED:", title)
        print(f"{URL}/app/lens#/edit/{new_id}")
    else:
        print("ERROR:", title, response.status_code, response.text)
