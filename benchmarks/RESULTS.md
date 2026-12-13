# Performance de la pipeline VitalStream — avant / après

Conditions identiques pour les deux mesures : 50 patients simulés pendant 5 minutes (environ 50 msg/s
sur `vitals.raw`), puis 90 s d'observation après l'arrêt du simulateur. La machine est un poste Windows
avec Docker Desktop. Les mesures sont produites par `scripts/benchmark.py`, et le tableau par
`scripts/benchmark_compare.py`. Les fichiers JSON bruts sont dans `benchmarks/results/`, qui n'est pas
versionné.

```
.venv/Scripts/python -I scripts/benchmark.py --label 05_final_5min --patients 50 --duration 300 --drain 90 --out benchmarks/results
.venv/Scripts/python -I scripts/benchmark_compare.py benchmarks/results/00_baseline_5min.json benchmarks/results/05_final_5min.json
```

## Tableau avant / après

| Mesure | Avant (baseline) | Après (final) | Évolution |
|---|---:|---:|---:|
| Requêtes Spark | 8 | 4 | ÷ 2 |
| Batch Spark p50 (pire requête) | 11 339 ms | 3 168 ms | −72 % |
| Batch Spark p95 (pire requête) | 13 074 ms | 5 127 ms | −61 % |
| Avertissements « falling behind » | 234 | 95 | −59 % |
| Débit vitals.raw | 49,8 msg/s | 49,9 msg/s | = |
| Lag Logstash p95 / max (messages) | 50 / 54 ¹ | 53 / 431 | voir ¹ |
| Alerte → MongoDB p50 | 32,2 s | 6,2 s | −81 % |
| Alerte → MongoDB p95 | 42,3 s | 9,9 s | −77 % |
| Alerte → Elasticsearch p50 | 32,7 s | 7,2 s | −78 % |
| Alerte → Elasticsearch p95 | 42,3 s | 11,9 s | −72 % |
| Agrégat 1 min : 1re écriture MongoDB p50 | 20,8 s | 13,6 s | −35 % |
| Agrégat 1 min : 1re écriture ES p50 | 122,0 s | 16,7 s | −86 % |
| Agrégat 1 min : finalisation MongoDB p50 | 18,5 s | 3,4 s | −82 % |
| Agrégat 1 min : finalisation ES p50 | 62,0 s | 6,4 s | −90 % |
| CPU Spark moyen / max | 171 / 501 % | 250 / 570 % | voir notes |
| RAM Spark max | 2 019 Mio | 2 321 Mio | +15 % |
| CPU Kafka moyen / max | 37,1 / 212,8 % ² | 22,8 / 188,2 % | voir ² |
| RAM Kafka max | 787 Mio | 682 Mio | −13 % |
| CPU Elasticsearch moyen / max | 7,6 / 46,4 % | 12,1 / 62,2 % | |
| RAM Elasticsearch max | 1 065 Mio | 1 059 Mio | = |
| CPU Logstash moyen / max | 7,2 / 98,0 % | 13,4 / 91,5 % | |
| RAM Logstash max | 858 Mio | 621 Mio | −28 % |
| CPU MongoDB moyen / max | 2,1 / 13,8 % | 6,5 / 71,3 % | |
| RAM MongoDB max | 308 Mio | 443 Mio | |
| CPU Kibana moyen / max | 9,6 / 120,2 % | 6,8 / 21,0 % | |
| RAM Kibana max | 646 Mio | 572 Mio | −11 % |

Définitions :
- *Batch Spark* : durée d'un micro-batch de la requête la plus lente.
- *Alerte → MongoDB / ES* : délai entre l'horodatage de la mesure vitale et l'apparition de l'alerte
  dans le puits.
- *1re écriture* : premier passage d'un agrégat dans le puits, moins `window_start`.
- *Finalisation* : dernière modification de l'agrégat, moins `window_end`.

Objectifs fixés au départ :
- **Batch Spark < 5 s** : atteint en p50 (3,2 s). En p95, on est à 5,1 s sur la requête d'agrégation
  1 min, qui tourne avec un trigger de 10 s.
- **Alerte visible < 10 s** : atteint pour MongoDB (p50 6,2 s, p95 9,9 s). Pour Elasticsearch, on est à
  p50 7,2 s, mais le p95 monte à 11,9 s.
- **Lag Logstash p95 < 100** : atteint (53 messages).

### ¹ Le lag Logstash de la baseline n'est pas comparable

La baseline mesurait le lag avec `kafka-consumer-groups.sh`, exécuté dans le conteneur Kafka toutes les
5 s environ. Chaque appel démarrait une JVM, si bien que les pics de lag tombaient entre deux
échantillons.

Depuis le commit `6e3ab53`, le lag est mesuré depuis l'hôte avec l'API admin de confluent-kafka
(`list_consumer_group_offsets` et `list_offsets`), toutes les 0,5 s, avec un seul client réutilisé et un
délai maximum de 5 s par appel.

À banc égal, avant le réglage de Logstash, le lag valait p95 170 et max 552 (mesure de référence
`04b`, 2 min). Après le réglage, il vaut p95 41 (mesure `04c`, 2 min) et p95 53 (mesure finale, 5 min).

### ² Biais sur le CPU Kafka dans les mesures antérieures à `6e3ab53`

Toutes les mesures prises avant le commit `6e3ab53` (baseline, étapes 1 à 3) incluent la JVM de
`kafka-consumer-groups.sh` lancée dans le conteneur Kafka. Leur CPU Kafka est donc surévalué :
- jusqu'à 121 % en moyenne pendant l'étape 2 ;
- 19,6 % seulement sur la mesure de référence `04b`, faite avec le nouveau banc sans rien changer
  d'autre.

Les 37,1 % de la baseline ne doivent donc pas servir de référence. La comparaison juste est
**19,6 % (`04b`) → 22,8 % (final)**. La hausse modérée s'explique par les commits d'offsets plus
fréquents de Logstash (toutes les 500 ms) et par le volume accru sur `vitals.agg`.

## Résumé des changements (un commit par étape, branche `perf/pipeline`)

1. **Kafka** (`2e904d4`)
   - Données dans un volume nommé (`kafka_data`). Elles étaient auparavant écrites dans `/tmp` et
     perdues à chaque recréation du conteneur.
   - Création automatique des topics désactivée. Le service `kafka-init` crée ou aligne les topics de
     `config/topics.yml` (partitions, rétention) de façon idempotente avant le démarrage de Spark et de
     Logstash.
2. **Spark** (`dedb9a8`)
   - 8 requêtes ramenées à 4 :
     - Les puits MongoDB et Kafka sont regroupés dans un même `foreachBatch`. Le batch est lu une seule
       fois, puis écrit en bulk upsert MongoDB et vers Kafka.
     - La DLQ est fusionnée dans la requête `alerts.raw`.
   - State store RocksDB, avec checkpointing par changelog et mémoire bornée.
   - `local[6]`, `shuffle.partitions = 6` (le nombre de partitions de `vitals.raw`),
     `maxOffsetsPerTrigger = 10000`.
   - Triggers : 2 s pour les alertes, 10 s pour les agrégats.
   - Z-score calculé par patient au lieu de par couple (patient, métrique). Résultats vérifiés
     identiques sur un jeu de test.
   - Nouveaux répertoires de checkpoint versionnés (`/chk/v4_rocksdb_foreachbatch`).
3. **MongoDB et Elasticsearch** (`f93eadc`)
   - Index MongoDB ajoutés pour les requêtes de l'API (`alerts {ward, ts}`, `vitals_agg {window_start}`
     et `{ward, window_start}`). Les plans d'exécution passent de COLLSCAN à IXSCAN.
   - Templates ES composables explicites :
     - 1 shard, 0 réplica ;
     - `refresh_interval` de 1 s pour les alertes et de 5 s pour les agrégats ;
     - `dynamic: false`, champs `keyword` avec sous-champ `.keyword` (compatibilité avec Kibana).
     - Les templates sont installés par Logstash au démarrage.
4. **Banc de mesure** (`6e3ab53`) : sonde de lag décrite plus haut.
5. **Logstash** (`d068ac5`)
   - Un input Kafka par topic, avec un consumer thread par partition (3 et 6).
   - `auto_commit_interval_ms = 500`, `max_poll_records` et `fetch_max_wait_ms` réduits.
   - Pipeline : 4 workers, batch de 500, délai de 10 ms.
   - Heap de 384 Mio, monitoring X-Pack désactivé.
   - Le champ `event` (dont `event.original`) est supprimé.
6. **Mise en production locale**
   - `.gitattributes` (`0980f03`) : fins de ligne LF.
   - Frontend (`d22b673`) :
     - valeurs arrondies (`DecimalPipe`) ;
     - image Docker de production : build Angular statique servi par nginx sur le port 4300, avec un
       proxy `/api` vers le backend.
   - Compose (`d73d7a9`) :
     - healthcheck sur chaque service ;
     - `depends_on` en `service_healthy` (ou `service_completed_successfully` pour `kafka-init`) ;
     - limites CPU et RAM par conteneur.
   - Kibana (`08b46ed`) :
     - dashboards réexportés dans `export/` avec des références corrigées (aucune référence manquante) ;
     - plage par défaut d'une heure ;
     - « Top Patients by Alerts » ajouté au dashboard 03.

## Points d'attention

- **Coût CPU de Spark.** Le CPU moyen de Spark augmente (171 % → 250 %), parce que la pipeline traite
  désormais les données au fil de l'eau au lieu d'accumuler du retard. Les batchs sont 3 à 4 fois plus
  courts et beaucoup plus fréquents (125 batchs d'alertes en 6,5 min). La limite du conteneur est de
  6 CPU et 3 Gio ; le pic de RAM mesuré est de 2,3 Gio.
- **Avertissements « falling behind » restants (95).** Ils viennent surtout de la requête
  `alerts_raw_dlq`, dont le batch p50 (2,0 s) est égal à son trigger (2 s). Le retard réel reste nul :
  `max_offsets_behind = 0` pour les 4 requêtes. Pour les faire disparaître, on peut passer ce trigger
  à 3 s, au prix d'environ 1 s de latence d'alerte.
- **Volume de `vitals.agg`.** Il augmente (environ 53 msg/s), parce que les agrégats sont émis en mode
  `update` : un message par mise à jour de fenêtre. Elasticsearch déduplique grâce au `document_id`
  calculé par empreinte.
- **Variance.** Les mesures intermédiaires ne duraient que 2 minutes et varient de ±20 % d'un essai à
  l'autre. Seules la baseline et la mesure finale ont des durées et des charges identiques.
- **Agrégats 5 min.** Les fenêtres de 5 min ne sont pas toutes refermées pendant les 90 s de vidange :
  leur indicateur de finalisation n'est pas significatif. Le tableau ne retient que les agrégats de
  1 min.
- **Mapping Elasticsearch.** Le nouveau mapping ne s'applique qu'aux index journaliers créés après son
  installation. Les index plus anciens gardent le mapping dynamique.
- **Healthcheck Logstash.** L'API HTTP de Logstash (port 9600) renvoie une réponse vide dans cet
  environnement, quelle que soit la version de l'image ou la taille du heap. Le healthcheck se contente
  donc de vérifier que le port TCP est ouvert.
- **Build Angular.** `ng build` (avec @angular/build 21.2 et esbuild 0.28) ne rend pas la main après
  un build réussi, parce que le service esbuild reste actif. `frontend/docker/ng-build.mjs` contourne
  le problème dans l'image Docker. Le wrapper pourra être retiré après une mise à jour corrective.
- **Anciens checkpoints Spark.** Les répertoires v3 et antérieurs sont toujours dans le volume
  `vitalstream_spark_chks`. Ils ne servent plus et peuvent être supprimés si on le décide.
