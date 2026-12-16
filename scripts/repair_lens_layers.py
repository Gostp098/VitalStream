"""Répare les visualisations Lens dont les identifiants de couche/colonnes sont incohérents.

Cause : scripts/create_risk_visualizations.py (avant correction) clonait un Lens en
remplaçant les UUID dans les valeurs mais pas dans les clés. La couche de la source de
données gardait donc l'ancien identifiant (et ses colonnes aussi), alors que la
visualisation et columnOrder pointaient vers les nouveaux : Lens n'affichait rien.

Réparation : pour chaque Lens incohérent, on retrouve le modèle sain qui possède les
mêmes clés de colonnes ; l'ordre des colonnes du modèle (columnOrder) donne la
correspondance ancien -> nouvel identifiant, appliquée aux clés. Idempotent.

Usage : .venv/Scripts/python -I scripts/repair_lens_layers.py [--dry-run]
"""
from __future__ import annotations

import argparse
import os
import sys

import requests

KIBANA = os.getenv("KIBANA_URL", "http://127.0.0.1:5601")
HEADERS = {"kbn-xsrf": "true", "Content-Type": "application/json"}


def layers_of(state: dict) -> dict:
    return state["datasourceStates"].get("formBased", {}).get("layers", {})


def vis_layer_ids(vis: dict) -> list[str]:
    if "layers" in vis:
        return [layer["layerId"] for layer in vis["layers"]]
    return [vis["layerId"]] if "layerId" in vis else []


def is_broken(state: dict) -> bool:
    layers = layers_of(state)
    if set(vis_layer_ids(state["visualization"])) != set(layers):
        return True
    return any(set(l["columnOrder"]) - set(l["columns"]) for l in layers.values())


def main() -> int:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    objs = requests.get(f"{KIBANA}/api/saved_objects/_find", params={"type": "lens", "per_page": 1000},
                        headers=HEADERS, timeout=30).json()["saved_objects"]
    healthy = [o for o in objs if not is_broken(o["attributes"]["state"])]
    repaired = 0
    for obj in objs:
        state = obj["attributes"]["state"]
        if not is_broken(state):
            continue
        layers = layers_of(state)
        new_layer_ids = vis_layer_ids(state["visualization"])
        if len(layers) != 1 or len(new_layer_ids) != 1:
            print(f"IGNORÉ (plusieurs couches) : {obj['attributes']['title']}")
            continue
        (old_layer_id, layer), = layers.items()
        old_cols = set(layer["columns"])
        template = next((h for h in healthy
                         for hl in layers_of(h["attributes"]["state"]).values()
                         if set(hl["columns"]) == old_cols), None)
        if template is None:
            print(f"IGNORÉ (modèle introuvable) : {obj['attributes']['title']}")
            continue
        template_order = next(iter(layers_of(template["attributes"]["state"]).values()))["columnOrder"]
        mapping = dict(zip(template_order, layer["columnOrder"]))
        layer["columns"] = {mapping[k]: v for k, v in layer["columns"].items()}
        new_layer_id = new_layer_ids[0]
        state["datasourceStates"]["formBased"]["layers"] = {new_layer_id: layer}
        refs = [dict(r, name=f"indexpattern-datasource-layer-{new_layer_id}")
                if r["name"].startswith("indexpattern-datasource-layer-") else r
                for r in obj["references"]]
        assert not is_broken(state), obj["attributes"]["title"]
        print(f"RÉPARÉ : {obj['attributes']['title']} ({obj['id'][:8]}) modèle={template['attributes']['title']}")
        if not args.dry_run:
            # POST overwrite=true remplace l'objet entier : PUT fusionnerait les
            # attributs et garderait l'ancienne couche à côté de la nouvelle.
            r = requests.post(f"{KIBANA}/api/saved_objects/lens/{obj['id']}", params={"overwrite": "true"},
                              headers=HEADERS, timeout=30,
                              json={"attributes": obj["attributes"], "references": refs})
            r.raise_for_status()
        repaired += 1
    print(f"{repaired} visualisation(s) réparée(s)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
