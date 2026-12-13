import json
import math
from datetime import datetime
from pathlib import Path


SCHEMA_PATH = Path(__file__).resolve().parent.parent / "schemas" / "vital_event.schema.json"

REQUIRED_FIELDS = {
    "event_id", "patient_id", "device_id", "ts", "heart_rate", "spo2",
    "temperature", "bp_sys", "bp_dia", "resp_rate", "ward", "battery",
    "scenario",
}
ALLOWED_SCENARIOS = {"normal", "synthetic_anomaly", "simulated_sensor_error"}
INTEGER_RANGES = {
    "heart_rate": (20, 250), "bp_sys": (50, 260), "bp_dia": (30, 160),
    "resp_rate": (4, 60), "battery": (0, 100),
}
NUMBER_RANGES = {"spo2": (50, 100), "temperature": (30, 45)}


def validate_event(event):
    """Valide un événement au format consommé par Spark."""
    if not isinstance(event, dict):
        return False, "L'événement doit être un objet JSON."

    missing = REQUIRED_FIELDS - event.keys()
    extra = event.keys() - REQUIRED_FIELDS
    if missing:
        return False, f"Champs manquants : {sorted(missing)}"
    if extra:
        return False, f"Champs inconnus : {sorted(extra)}"

    for field in ("event_id", "patient_id", "device_id", "ward", "ts"):
        if not isinstance(event[field], str) or not event[field].strip():
            return False, f"{field} doit être une chaîne non vide."
    try:
        datetime.fromisoformat(event["ts"].replace("Z", "+00:00"))
    except ValueError:
        return False, "ts doit être une date ISO-8601 valide."

    for field, (minimum, maximum) in INTEGER_RANGES.items():
        value = event[field]
        if type(value) is not int or not minimum <= value <= maximum:
            return False, f"{field} doit être un entier entre {minimum} et {maximum}."
    for field, (minimum, maximum) in NUMBER_RANGES.items():
        value = event[field]
        if type(value) not in (int, float) or not math.isfinite(value) or not minimum <= value <= maximum:
            return False, f"{field} doit être un nombre fini entre {minimum} et {maximum}."
    if event["bp_dia"] >= event["bp_sys"]:
        return False, "bp_dia doit être inférieure à bp_sys."
    if event["scenario"] not in ALLOWED_SCENARIOS:
        return False, "Scénario inconnu."
    return True, "Événement valide."


def main():
    if not SCHEMA_PATH.exists():
        raise FileNotFoundError(f"Schéma introuvable : {SCHEMA_PATH}")
    input_path = Path(__file__).resolve().parent.parent / "data" / "sample_events.jsonl"
    valid_count = invalid_count = 0
    with input_path.open("r", encoding="utf-8") as file:
        for line_number, line in enumerate(file, start=1):
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                invalid_count += 1
                print(f"Ligne {line_number} : JSON invalide.")
                continue
            valid, message = validate_event(event)
            if valid:
                valid_count += 1
            else:
                invalid_count += 1
                print(f"Ligne {line_number} : {message}")
    print(f"Événements valides : {valid_count}")
    print(f"Événements invalides : {invalid_count}")


if __name__ == "__main__":
    main()
