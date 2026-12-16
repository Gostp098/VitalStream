#!/bin/sh
# Répare les points de reprise Spark après une coupure brutale (PC éteint sans arrêt
# de Docker) : symptôme « Incomplete log file » et Spark qui redémarre en boucle.
# Chaque requête est ramenée au dernier lot intact ; Spark retraite ensuite depuis
# Kafka (rétention 7 jours). Les fichiers retirés sont DÉPLACÉS en quarantaine, jamais supprimés.
#
# Usage (depuis la racine du projet, Git Bash) :
#   docker compose stop spark
#   MSYS_NO_PATHCONV=1 docker run --rm -v vitalstream_spark_chks:/chk -v "$PWD/scripts/repair_spark_checkpoints.sh:/r.sh:ro" alpine sh /r.sh            # simulation
#   MSYS_NO_PATHCONV=1 docker run --rm -v vitalstream_spark_chks:/chk -v "$PWD/scripts/repair_spark_checkpoints.sh:/r.sh:ro" alpine sh /r.sh --apply
#   docker compose start spark
set -e
ROOT=/chk/v4_rocksdb_foreachbatch
Q=/chk/_quarantine_$(date +%Y%m%d_%H%M%S)
APPLY=$1
cd "$ROOT"
for q in agg_1m agg_5m alerts_raw_dlq_zscore_by_patient alerts_storm_by_source; do
  # indices abîmés : offsets/N, commits/N, state/*/*/V.changelog|V.zip vides
  d=$( { find "$q/offsets" "$q/commits" -type f -size 0 ! -name '.*' | sed -E 's#.*/##';
         find "$q/state" -type f -size 0 \( -name '*.changelog' -o -name '*.zip' \) ! -name '.*' \
           | sed -E 's#.*/([0-9]+)\.(changelog|zip)$#\1#'; } | sort -n | head -1)
  if [ -z "$d" ]; then echo "$q : intact"; continue; fi
  B=$((d - 2)); V=$((B + 1))
  # contrôles : le lot B et la version d'état B+1 doivent être intacts
  [ -s "$q/offsets/$B" ] && [ -s "$q/commits/$B" ] || { echo "$q : lot $B incomplet, arrêt"; exit 1; }
  for part in "$q"/state/*/*; do
    [ -s "$part/$V.changelog" ] || [ -s "$part/$V.zip" ] || { echo "$q : état $V absent dans $part, arrêt"; exit 1; }
  done
  moved=0
  for f in $(find "$q/offsets" "$q/commits" -type f | sed -nE "s#^(.*/)\.?([0-9]+)(\.crc)?\$#\2 &#p" \
             | awk -v B="$B" '$1 > B {print $2}'); do
    moved=$((moved + 1)); [ "$APPLY" = "--apply" ] && { mkdir -p "$Q/$(dirname "$f")"; mv "$f" "$Q/$f"; }
  done
  for f in $(find "$q/state" -type f | sed -nE "s#^(.*/)\.?([0-9]+)\.(changelog|zip)(\.crc)?\$#\2 &#p" \
             | awk -v V="$V" '$1 > V {print $2}'); do
    moved=$((moved + 1)); [ "$APPLY" = "--apply" ] && { mkdir -p "$Q/$(dirname "$f")"; mv "$f" "$Q/$f"; }
  done
  if [ "$APPLY" = "--apply" ]; then verb="déplacés vers $Q"; else verb="à déplacer (simulation)"; fi
  echo "$q : premier lot abîmé $d -> on garde jusqu'au lot $B (état $V), $moved fichiers $verb"
done
