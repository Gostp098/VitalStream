#!/usr/bin/env bash
# Réimporte un export Kibana (par défaut le dashboard 03) avec overwrite : mêmes
# identifiants, donc aucun doublon. Usage :
#   bash scripts/import_kibana.sh [fichier.ndjson]      (KIBANA_URL=http://localhost:5601 par défaut)
set -euo pipefail
KIBANA_URL="${KIBANA_URL:-http://localhost:5601}"
FILE="${1:-kibana/dashboards/03-clinical-risk.ndjson}"

[ -f "$FILE" ] || { echo "Fichier introuvable : $FILE" >&2; exit 1; }
response=$(curl -sS -X POST "$KIBANA_URL/api/saved_objects/_import?overwrite=true" \
  -H "kbn-xsrf: true" --form "file=@$FILE")
echo "$response"
case "$response" in
  *'"success":true'*) echo "Import réussi : $FILE" ;;
  *) echo "Import en échec : $FILE" >&2; exit 1 ;;
esac
