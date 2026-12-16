# VitalStream — cahier des charges et documentation technique

**État du document :** description de l’implémentation observée dans le dépôt. Les scénarios de démonstration et les objectifs ne constituent pas des résultats médicaux ni une preuve de déploiement en production.

## 1. Présentation, contexte et objectifs

VitalStream est un prototype pédagogique de traitement de télémétrie médicale synthétique. Il illustre la collecte d’événements de constantes vitales, leur transport dans Kafka, le traitement continu avec Spark Structured Streaming, la validation, la détection de valeurs atypiques, puis leur stockage et leur exploration.

Le problème abordé est celui du traitement de flux de mesures volumineux et potentiellement imparfaits : les messages doivent être validés, les événements invalides isolés, les mesures regroupées dans le temps et les alertes répétitives limitées. Le système n’est pas un dispositif médical, ne traite pas des données de patients réels et ne fournit pas de recommandation clinique.

Objectifs du prototype :

- générer des données reproductibles, des épisodes synthétiques et des erreurs injectées ;
- transporter les événements dans cinq topics Kafka ;
- valider les événements en Python et dans le flux Spark ;
- conserver les événements invalides dans une DLQ avec leur contenu et leur cause ;
- calculer des agrégats glissants et des alertes ;
- démontrer l’écriture idempotente dans MongoDB et Elasticsearch ;
- exposer un frontend de démonstration et des objets de visualisation Kibana.

## 2. Besoins

### Fonctionnels

1. Produire un événement JSON par mesure avec identifiant, patient synthétique, appareil, horodatage, constantes, service, batterie et scénario.
2. Publier les événements dans `vitals.raw`.
3. Rejeter les événements incomplets, mal formés, hors plage, incohérents ou portant un scénario inconnu.
4. Publier les rejets dans `vitals.dlq` avec l’événement original et le motif.
5. Dédupliquer les mesures par `event_id` dans la fenêtre couverte par le watermark.
6. Calculer des fenêtres de 1 et 5 minutes, des alertes par seuil, des alertes statistiques Z-score et appliquer un anti-rafale.
7. Écrire les agrégats et alertes dans MongoDB et distribuer les événements destinés à Elasticsearch par Kafka et Logstash.
8. Permettre de consulter les écrans Dashboard, Patients, Alertes et Monitoring ; les filtres côté interface opèrent sur les exemples locaux.

### Non fonctionnels et limites

- Chaque requête Spark utilise son propre sous-répertoire de checkpoint sous `CHECKPOINT_DIR`.
- Le traitement conserve un watermark de 30 secondes et les événements tardifs au-delà de cette limite peuvent ne plus contribuer à l’état temporel attendu.
- Les sorties MongoDB utilisent des upserts ; l’indexation Logstash utilise une clé déterministe.
- Les seuils YAML sont indicatifs et pédagogiques, non cliniques.
- La configuration Compose utilise des protocoles non authentifiés adaptés à un environnement local de démonstration uniquement.
- Un backend FastAPI est présent et expose les vues du dashboard, les patients et l’administration des comptes. Son démarrage et l’intégration avec MongoDB doivent être confirmés dans l’environnement de démonstration.
- Disponibilité, sécurité de production, conformité, haute disponibilité et exactitude clinique ne sont pas garanties.

## 3. Architecture globale

```text
simulateur Python
      │ vitals.raw
      ▼
Kafka ──► Spark Structured Streaming
             ├── validation ──► vitals.dlq
             ├── fenêtre 1m / 5m ──► vitals.agg ──► Logstash ──► Elasticsearch
             │                                      └──────────► MongoDB.vitals_agg
             └── seuils + Z-score + anti-rafale ──► alerts ──► Logstash ──► Elasticsearch
                                                        └────► MongoDB.alerts

Frontend Angular : interface reliée au backend FastAPI par HTTP et cookie de session
Kibana : exploration et visualisations des index Elasticsearch
```

Fichiers principaux : `docker-compose.yml`, `simulator/simulator.py`, `simulator/validator.py`, `schemas/vital_event.schema.json`, `config/topics.yaml`, `config/thresholds.yaml`, `spark-jobs/streaming_app.py`, `logstash.conf`, `scripts/create_clinical_visualizations.py` et `frontend/`.

## 4. Composants, technologies et versions

| Composant | Technologie configurée | Rôle |
|---|---|---|
| Bus | Apache Kafka `3.8.0` | Topics de mesures, agrégats, alertes et DLQ |
| Calcul | Apache Spark `3.5.3`, mode local `[4]` | Validation et flux d’agrégation/détection |
| Connecteur Spark Kafka | `spark-sql-kafka-0-10_2.12:3.5.3` | Lecture/écriture Kafka |
| Stockage documents | MongoDB `7` | Collections `vitals_agg` et `alerts` |
| Routage et ingestion | Logstash `8.15.0` | Lecture Kafka, horodatage, empreinte et indexation |
| Recherche/analytique | Elasticsearch `8.15.0` | Index `alerts-*`, `vitals-agg-*` |
| Tableaux analytiques | Kibana `8.15.0` | Data views et Lens sauvegardés |
| Interface | Angular `21.2.x`, Chart.js `4.6.x` | Pages de démonstration responsives |
| Simulateur | Python de l’image Spark, UUID, JSON | Mesures et anomalies synthétiques |

Les dépendances Python ajoutées à l’image Spark sont `pymongo`, `pyyaml`, `pandas==2.0.3` et `pyarrow==12.0.1`. Les autres bibliothèques Python du poste de développement ne sont pas toutes épinglées par un fichier de dépendances racine.

## Authentification et autorisations RBAC

Le backend FastAPI conserve les comptes et sessions dans MongoDB. Les mots de passe sont hachés avec `pwdlib` (configuration recommandée, Argon2 disponible via la dépendance optionnelle); les cookies de session sont `HttpOnly`, `SameSite=Lax`, expirent après huit heures et ne contiennent qu’un jeton aléatoire dont le condensat est stocké côté serveur. `/auth/logout` révoque la session. Le réglage `COOKIE_SECURE` doit être activé derrière HTTPS.

L’inscription publique crée un compte médecin inactif. Seul un utilisateur authentifié ayant le rôle `admin` peut lister, créer, activer, désactiver ou modifier les rôles et périmètres des comptes, ou gérer les services. La désactivation et les changements de rôle ou de périmètre invalident les sessions concernées. Les routes Angular améliorent la navigation, mais les permissions sont appliquées côté FastAPI.

Les périmètres de patients et de services sont cumulatifs lorsqu’ils sont fournis. Un périmètre vide pour un rôle non global échoue fermé. Le chef médical a un périmètre clinique hospitalier global; l’administrateur a accès global et aux fonctions de gestion; le chef de bloc, le médecin et l’infirmier sont restreints par leurs services et/ou patients affectés. Ces règles et la révocation doivent être vérifiées par les tests backend et des essais API avec chaque rôle avant de considérer le RBAC validé. Les tests d’intégration RBAC ne sont pas encore établis comme preuve dans cette documentation.

## 5. Événements, topics et validation

Le schéma `schemas/vital_event.schema.json` est le contrat des mesures. Champs requis : `event_id`, `patient_id`, `device_id`, `ts`, `heart_rate`, `spo2`, `temperature`, `bp_sys`, `bp_dia`, `resp_rate`, `ward`, `battery`, `scenario`. Les plages et les scénarios autorisés sont décrits par le schéma et repris par le validateur Python et Spark. La tension diastolique doit être inférieure à la tension systolique.

Le simulateur génère des identifiants UUID, des variations de base et des épisodes de tachycardie, hypoxie ou fièvre. Il peut injecter environ 0,5 % de mesures corrompues et écrire une vérité terrain pour l’évaluation. Ce générateur ne représente pas des observations cliniques réelles.

| Topic | Usage | Rétention déclarée dans `config/topics.yaml` |
|---|---|---:|
| `vitals.raw` | événements d’entrée | 7 jours |
| `vitals.agg` | agrégats 1m/5m | 7 jours |
| `alerts` | alertes filtrées consommées par Logstash | 30 jours |
| `alerts.raw` | alertes avant anti-rafale | 7 jours |
| `vitals.dlq` | rejets de validation | 30 jours |

Le validateur Python est un outil local d’inspection des fichiers JSONL. Dans Spark, `from_json` et les contrôles de champs/ranges construisent la DLQ. La valeur publiée contient le JSON d’entrée sous `event` et le motif sous `reason`.

## 6. Traitements Spark

Spark lit `vitals.raw` avec `startingOffsets=latest` pour une nouvelle requête ; lorsque le checkpoint existe, ses offsets restaurés priment. Le flux ajoute `ts_event`, applique un watermark de `30 seconds`, puis `dropDuplicatesWithinWatermark(["event_id"])`.

Les agrégats regroupent par patient et fenêtre : fenêtre de 1 minute glissant toutes les 10 secondes, et fenêtre de 5 minutes glissant toutes les minutes. Les résultats sont envoyés à `vitals.agg` et écrits dans `vitals_agg` avec la clé d’upsert `(patient_id, window_start, window_size)`.

Les alertes par seuil utilisent les seuils d’avertissement et critiques de `config/thresholds.yaml`. Une mesure au-dessus d’une borne haute ou sous une borne basse produit son niveau correspondant. La détection Z-score conserve jusqu’à 300 valeurs par patient et métrique, attend au moins 30 valeurs, signale au-delà de 3 écarts-types et classe critique à partir de 5. L’anti-rafale regroupe par patient, métrique et gravité, et limite les émissions à une par période de 300 secondes selon l’état conservé dans Spark.

Les sorties sont des requêtes indépendantes : Kafka et MongoDB ont des checkpoints distincts pour chaque flux. Le champ de déduplication a évolué de `(patient_id, ts_event)` à `event_id`. Les anciens checkpoints contiennent toujours l’ancien schéma d’état ; Spark 3.5.3 les refuse avec `StateSchemaNotCompatible` s’ils sont réutilisés. Les flux dépendant de `clean` utilisent donc des chemins versionnés `*_event_id_v2`, sans suppression ni écrasement des anciens checkpoints. Une nouvelle requête Kafka sans checkpoint commence à `latest` : la reprise repart des mesures entrantes, sans rejouer l’historique, mais le traitement ne reconstitue pas l’état de déduplication antérieur et peut laisser un intervalle non traité pendant une interruption. Le cache Ivy des connecteurs Spark est stocké dans un volume Docker distinct pour survivre aux recréations du conteneur. Il ne faut jamais démarrer un second processus sur le même répertoire de checkpoints pendant que le service l’utilise.

## 7. MongoDB, Logstash et Elasticsearch

`mongo_sink` transforme chaque micro-lot en opérations `UpdateOne(..., upsert=True)`, exécutées par partition. Les agrégats ciblent `vitals_agg` ; les alertes ciblent `alerts`. Les clés naturelles actuelles sont respectivement `(patient_id, window_start, window_size)` et `(patient_id, ts, metric, source)`.

Logstash consomme `alerts` et `vitals.agg`, ajuste `@timestamp`, calcule une latence pour les alertes et une empreinte SHA-256 pour l’identifiant Elasticsearch. Pour les alertes, la clé repose sur patient, horodatage, métrique et source ; pour les agrégats, sur patient, début de fenêtre et taille de fenêtre. L’action `index` avec un `_id` stable remplace le document de même identifiant dans le même index journalier, ce qui rend la réindexation d’un même événement idempotente sans effacer l’historique.

Les nouveaux consommateurs Kafka et Spark peuvent relire des offsets selon leurs checkpoints et leur groupe. Le groupe Logstash utilise maintenant `auto_offset_reset=latest` pour une partition sans offset validé ; ses offsets déjà commités sont conservés et repris. Les offsets ne remplacent pas l’idempotence à la destination. `startingOffsets=earliest` dans le flux secondaire `alerts.raw` ne s’applique qu’à une nouvelle requête sans checkpoint ; cette lecture peut rejouer l’historique, d’où la nécessité de conserver des identifiants de sortie stables.

Les champs d’agrégat réels comprennent `avg_heart_rate`, `avg_spo2`, `avg_temperature` et `avg_bp_sys`. `scripts/create_clinical_visualizations.py` associe ces noms aux quatre visualisations cliniques correspondantes. Le script met à jour des Lens déjà sauvegardés et échoue si un objet ou une colonne moyenne attendue est absent ; la présence du script seule ne prouve pas que les objets Kibana existent ni qu’ils sont visibles avec des données.

## 8. Frontend Angular

Les routes sont `/dashboard`, `/patients`, `/alerts` et `/monitoring`, dans un layout partagé avec sidebar, en-tête et routeur. Les tableaux patients et alertes disposent de recherche et filtre ; `/admin/users` (administrateur) gère comptes et services. Aucune courbe n’est tracée dans Angular (la dépendance Chart.js n’est pas utilisée) : les séries temporelles sont consultables dans les dashboards Kibana.

Les écrans lisent l’API FastAPI (session par cookie) : tableau de bord, patients, alertes et agrégats proviennent de MongoDB, filtrés par rôle côté serveur. Les erreurs d’API sont affichées dans un bandeau. L’interface est en français (libellés des mesures, gravités et services, dates et nombres en locale `fr-FR`, horodatages en UTC) et signale les valeurs hors seuils selon `config/thresholds.yaml`. Les écrans ne se rafraîchissent pas automatiquement. Les données restent synthétiques et sont présentées comme telles. Le rapport `docs/RAPPORT_AUDIT_2026-12.md` détaille l’état vérifié de chaque besoin.

## 9. Installation et exploitation

Prérequis : Docker Desktop avec Compose, Node.js/npm compatibles avec Angular 21 et Python. Depuis la racine du dépôt :

```powershell
docker compose up -d --build
docker compose ps
```

Ports locaux : Kafka `9092`, MongoDB `27017`, Elasticsearch `9200`, Kibana `5601`. Pour le frontend :

```powershell
cd frontend
npm ci
npm start
```

Le serveur Angular est disponible à `http://localhost:4200`. Pour lancer le simulateur vers Kafka depuis la racine :

```powershell
python simulator/simulator.py --patients 5 --duration 60 --kafka --kafka-server localhost:9092
```

Pour arrêter les processus sans supprimer les données : `docker compose stop`. Les volumes `mongo_data`, `es_data` et `vitalstream_spark_chks` portent des données et checkpoints ; ne pas employer les commandes de suppression des volumes/prune lors d’une opération normale.

## 10. Tests, résultats et modifications

L’historique fourni indique 12 tests unitaires réussis, une compilation syntaxique Python, des contrôles JSON/YAML et un test d’intégration isolé. Cet historique n’est pas une exécution effectuée pendant cette finalisation. Les mesures opérationnelles et tests exécutés pendant la finalisation sont rapportés séparément dans le compte rendu de livraison, avec leurs limites.

Ajouts/finalisations constatés dans le dépôt : identifiant d’événement et contrat unifié ; DLQ enrichie ; agrégats 1m/5m, watermark et Z-score ; anti-rafale avec état ; sorties MongoDB upsert ; empreintes Elasticsearch ; scripts Kibana ; interface Angular avec routes et écrans. La finalisation a également complété les écrans Patients, Alertes et Monitoring, rendu explicites les données d’exemple et corrigé la création des alertes de niveau warning à partir des seuils YAML.

## 11. Sécurité, fiabilité et erreurs

Les conteneurs Elasticsearch/Kibana sont configurés sans sécurité activée et Kafka/MongoDB n’utilisent pas d’authentification dans Compose. Ne pas exposer cette configuration à un réseau non fiable. Le mode local Spark ne fournit ni tolérance multi-nœuds ni redondance du broker. Les checkpoints assurent la reprise des offsets et de l’état tant qu’ils sont conservés ; les effets secondaires doivent aussi rester idempotents.

Les rejets de mesures sont isolés par la DLQ. Les défaillances de Kafka, les erreurs Spark et les échecs d’écriture MongoDB doivent être diagnostiqués dans les journaux des services. Une indisponibilité commune des dépendances peut interrompre Spark ; la configuration Compose finale ajoute un arrêt gracieux, des délais RPC/heartbeat plus larges et une politique de redémarrage du service.

## 12. Limites et évolutions possibles

- Implémenter une API backend authentifiée et des données de démonstration séparées des données opérationnelles.
- Ajouter des contrats API, états de chargement/erreur réels et tests de parcours frontend.
- Configurer secrets, TLS, ACL Kafka, auth MongoDB/Elastic et contrôle d’accès Kibana.
- Établir des tests de charge et de reprise reproductibles, avec isolation explicite des checkpoints.
- Ajouter alerting sur la santé du broker, les retards de consommation, la DLQ et la latence de traitement.
- Formaliser la politique de rétention, les versions des dépendances Python et les schémas d’index.
- Évaluer tout seuil avec des professionnels et des données appropriées avant un usage autre que pédagogique.

## 13. État d’exploitation constaté pendant la finalisation

Vérifications effectuées le 9 décembre 2026 (heure locale du projet) :

- `docker compose config -q` a réussi. Le dernier état `docker compose ps` observé montrait Kafka, MongoDB, Elasticsearch, Kibana, Logstash et Spark à l’état `Up`.
- Le premier redémarrage contrôlé de Spark a révélé la cause précise de l’échec : Spark 3.5.3 a refusé le checkpoint de déduplication existant. Le schéma sauvegardé avait pour clé `(patient_id, ts_event)` alors que le code demande maintenant `event_id`; l’erreur `StateSchemaNotCompatible` a arrêté la requête, puis les sorties Py4J/RPC ont échoué en cascade. Le service a été arrêté proprement. Les anciens checkpoints sont conservés et les flux touchés passent sur des répertoires `*_event_id_v2` indépendants.
- Après le basculement vers les checkpoints `event_id_v2`, Spark a démarré sans nouvelle erreur `StateSchemaNotCompatible` et sans redémarrage automatique observé. Deux événements explicitement synthétiques ont traversé Kafka, Spark, MongoDB, Logstash et Elasticsearch : un événement à 115 bpm a produit une alerte `WARNING`, l’autre à 140 bpm une alerte `CRITICAL`. MongoDB contient 22 agrégats (11 fenêtres par événement) et 2 alertes de test ; Elasticsearch contient les deux alertes dans l’index du jour, avec des identifiants SHA-256 déterministes. Les horodatages enregistrés montrent une latence élevée lors de ce test de redémarrage (environ 587 s et 322 s) ; cela ne mesure pas le débit nominal. Les événements synthétiques restent dans Kafka et les documents associés dans les sinks. L’API Spark UI n’a pas permis de contrôler individuellement les états des requêtes.
- Kafka a répondu à l’administration de topics et a retourné les cinq topics déclarés.
- Avant le redémarrage Logstash, le groupe `logstash-vitalstream` avait des offsets commités pour toutes ses partitions et un retard de zéro. Après redémarrage, les journaux ont confirmé la reprise aux offsets commités. Aucun historique ni offset n’a été supprimé.
- Kibana a retourné les quatre visualisations Lens cliniques attendues avec, dans l’ordre, les champs `avg_heart_rate`, `avg_spo2`, `avg_temperature` et `avg_bp_sys`. Elasticsearch a confirmé ces quatre champs de type `float` et agrégeables. Cela vérifie les objets et champs, pas leur rendu visuel dans un navigateur.
- Elasticsearch contenait 13 alertes dans `alerts-2026.12.09`. Une agrégation par patient/horodatage/métrique/source a trouvé cinq clés avec deux documents chacune : il s’agit des doublons historiques décrits dans le cahier des charges. Les documents n’ont pas été supprimés. L’index contenait aussi des identifiants Elasticsearch auto-générés, cohérents avec l’ancienne sortie non idempotente. La configuration actuelle utilise une empreinte SHA-256 comme `_id` et Logstash démarre `latest` si un offset manque.
- `npm.cmd run build` a réussi avec Angular 21 et a prérendu cinq routes. Le serveur Angular temporaire a retourné HTTP 200 pour `/dashboard`, `/patients`, `/alerts` et `/monitoring` ; il a ensuite été arrêté. Ces pages affichent des données statiques de démonstration.
- `python -m py_compile spark-jobs/streaming_app.py simulator/simulator.py simulator/validator.py` a réussi. La suite unitaire et l’ancien test d’intégration complet n’ont pas été relancés ; les 12 tests mentionnés dans l’historique utilisateur restent des résultats antérieurs non réexécutés pendant cette finalisation. Un test de fumée ciblé a publié deux événements explicitement synthétiques après le redémarrage Spark.

## 14. Finalisation authentification et API

Cette section remplace les constats historiques des sections 2, 8, 9, 10 et 12 qui indiquaient l’absence de backend. Le backend ajouté est une API de démonstration reliée au MongoDB existant. Les fiches, mesures et alertes restent synthétiques et ne constituent pas un dossier patient ni un dispositif médical.

### Architecture et démarrage

```text
Angular :4200 ── cookie HttpOnly ──> FastAPI :8000 ──> MongoDB :27017
                                             ├── users / sessions / departments
                                             ├── patients / vitals_agg / alerts
Kafka → Spark → MongoDB et Logstash → Elasticsearch → Kibana (pipeline existant)
```

Le nouveau service Compose `backend` utilise `backend/Dockerfile`, Python 3.12, FastAPI, Uvicorn, PyMongo et `pwdlib` avec Argon2id. Il ne réinitialise aucune base et ne supprime aucun volume. Pour le premier lancement, fournir les identifiants d’administration au processus Compose dans PowerShell :

```powershell
$env:VITALSTREAM_ADMIN_EMAIL = 'admin@vitalstream.demo'
$env:VITALSTREAM_ADMIN_PASSWORD = '<mot de passe fort de démonstration, 12 caractères minimum>'
docker compose up -d --build backend
```

Le bootstrap ne crée un administrateur que si aucun compte admin n’existe. Conserver les variables dans un gestionnaire de secrets local pour les futurs redémarrages/recréations. Pour un environnement HTTPS, définir `VITALSTREAM_COOKIE_SECURE=true` et adapter `VITALSTREAM_CORS_ORIGINS`. Accès : frontend `http://localhost:4200`, API `http://localhost:8000`, OpenAPI `/docs`, Kibana `http://localhost:5601`, Elasticsearch `http://localhost:9200`.

### Comptes, rôles et permissions

La collection `users` stocke `email` unique normalisé, `full_name`, `password_hash` Argon2id, `role`, `departments`, `patient_ids`, `active` et `created_at`. Les sessions opaques durent au plus huit heures et sont stockées dans `sessions` sous forme d’empreinte SHA-256 avec index TTL. Le navigateur reçoit le jeton uniquement dans un cookie `HttpOnly`, `SameSite=Lax`; le flag `Secure` est configurable. Les mutations contrôlent l’origine et exigent un en-tête CSRF personnalisé.

| Rôle | Périmètre |
|---|---|
| `admin` | Supervision globale, gestion des comptes et services |
| `chief_physician` | Supervision clinique globale (tous services), sans accès à l’administration ; les services attribués sont ignorés pour la lecture |
| `operating_room_lead` | Services attribués au bloc; aucune fiche de bloc n’existe dans les jeux actuels |
| `physician` | Identifiants patients affectés et/ou services attribués |
| `nurse` | Patients, mesures et alertes des services attribués |

L’inscription publique crée obligatoirement un compte `physician` inactif, sans périmètre. L’administrateur valide le compte et attribue les rôles/services/patients. Les filtres sont appliqués côté API; une portée vide renvoie zéro donnée. Services de démonstration connus : `cardiologie`, `reanimation`, `urgences`, `pediatrie`, `medecine_generale`; patients pseudonymisés `P-####`. Les fiches ne contiennent pas de noms de patients réels.

### API et interface

- `POST /auth/register`, `POST /auth/login`, `GET /auth/me`, `POST /auth/logout` : inscription limitée et sessions.
- `GET /users`, `POST /users`, `PATCH /users/{id}` : administration des comptes, administrateur uniquement.
- `GET /departments`, `POST /departments` : gestion des services, administrateur uniquement.
- `GET /patients`, `GET /dashboard/overview`, `/dashboard/alerts`, `/dashboard/vitals` : lectures filtrées par rôle/service/patient.
- `GET /health` : état de l’API et de la connexion MongoDB.

Angular protège les pages par garde de session; la route de gestion des utilisateurs exige `admin`. Dashboard, Patients, Alertes et Monitoring lisent les collections MongoDB. Les données affichées restent explicitement synthétiques. Le monitoring montre les fenêtres Spark stockées; la collection ne conserve pas de séries brutes à la seconde.

### Limites de sécurité et d’usage

Le stack local n’active pas TLS ni l’authentification native de MongoDB, Kafka ou Elasticsearch : ne pas l’exposer à un réseau non fiable. Il manque une limitation des tentatives de connexion, la récupération de mot de passe et un journal d’audit immuable. Le compte chef de bloc n’aura pas de données avant l’ajout d’un service de bloc au référentiel. Les alertes sont consultables, mais leur acquittement n’est pas implémenté. Les résultats réels de tests/API/Docker de cette livraison seront consignés après exécution ci-dessous.


## 15. Résultats d’exécution de l’authentification

Vérifications réellement effectuées pendant cette finalisation :

- `docker compose config -q` et compilation syntaxique Python (`backend/app/main.py`, les tests backend et les scripts du pipeline) réussis.
- `python -m pytest -q tests/unit` : 12 tests réussis.
- `npm run build` : compilation Angular réussie, deux routes publiques prérendues; les routes métier sont rendues côté client pour éviter les appels API pendant le prérendu.
- `npm test -- --watch=false` : 2 tests Angular réussis après remplacement de l’assertion générée `Hello, frontend`, devenue obsolète, par la vérification du `router-outlet`.
- Le serveur Angular de développement a servi `GET /login` en HTTP 200; son processus temporaire a ensuite été arrêté.
- `GET /health` FastAPI a répondu 200 avec MongoDB connecté; le document OpenAPI expose `/auth`, `/users`, `/departments`, `/patients` et les endpoints du dashboard.
- Parcours HTTP : accès anonyme au dashboard refusé (401); connexion admin réussie; inscription avec tentative `role=admin` créée en `physician` inactif; connexion refusée avant validation; activation par l’administrateur; connexion réussie après validation. Les comptes infirmier et médecin ont été créés. L’infirmière n’a vu que `cardiologie`, le médecin que `P-0001`; l’infirmière a reçu 403 sur la gestion des comptes; une origine externe a été refusée (403). Le premier essai a révélé une réponse de déconnexion mal formée; après correction, `logout` a répondu 204 et `/auth/me` 401.
- Les services préexistants Kafka, MongoDB, Elasticsearch, Kibana, Logstash et Spark sont restés `Up`; le backend est aussi `Up`. Aucun volume, checkpoint, index ou historique n’a été supprimé. Compose a signalé des conteneurs orphelins de tests Spark; ils sont restés en place.
- Le simulateur a publié deux événements synthétiques dans `vitals.raw` (`--patients 1 --duration 2 --episode-rate 1 --corrupt-rate 0`). MongoDB a ensuite montré un nouvel agrégat pour `P-0001`, fenêtre `2026-12-10T02:07:20Z`, `avg_spo2=86.4`, `event_count=1`. En revanche, la dernière alerte de ce patient exposée par l’API datait encore du 9 décembre; la propagation de l’alerte de cet événement vers MongoDB `alerts` et Elasticsearch n’est donc pas confirmée. Des timeouts de métadonnées Kafka/Spark ont également été observés. Le test de propagation vers l’alerte et Elasticsearch reste réservé et n’est pas déclaré réussi.

Comptes de démonstration créés dans `vitalstream.users` (usage local uniquement) :

| E-mail | Rôle et périmètre | Mot de passe de démonstration |
|---|---|---|
| `admin@vitalstream.demo` | Administrateur | `VitalStream-Demo-Admin-2026!` |
| `signup@vitalstream.example.org` | Médecin approuvé, service `cardiologie` | `VitalStream-Demo-Signup-2026!` |
| `nurse.demo@vitalstream.example.org` | Infirmier·ère, service `cardiologie` | `VitalStream-Demo-Nurse-2026!` |
| `physician.demo@vitalstream.example.org` | Médecin affecté à `P-0001` | `VitalStream-Demo-Doctor-2026!` |

Ces mots de passe sont réservés à la démonstration. MongoDB ne stocke que leurs hachages. Les doublons Elasticsearch antérieurs signalés plus haut sont conservés sans modification.

**Verdict : PRÊT AVEC RÉSERVES** pour la démonstration de l’authentification et des périmètres. La remontée des nouvelles alertes dans MongoDB/Elasticsearch n’est pas validée par cette exécution; aucune utilisation hospitalière réelle ou clinique n’est validée.

## 16. Diagnostic et dernière validation du pipeline d'alertes — 10 décembre 2026

### Diagnostic observé avant toute correction

- Kafka répond à l'administration des topics, mais ses clients subissent des latences intermittentes. Les topics `vitals.raw` (6 partitions), `alerts.raw` (3), `alerts` (3) et `vitals.agg` (6) existent, avec un seul broker et une réplication RF=1. Le groupe `logstash-vitalstream` avait précédemment un lag nul; cette observation antérieure ne prouve pas son état après le scénario final.
- Les journaux Spark des 8 dernières minutes contiennent `TimeoutException: Timed out waiting for a node assignment` lors de `listOffsets` sur le broker 1, ainsi que des échecs `describeTopics`. Spark ne peut donc pas interroger de façon fiable les offsets source.
- Kafka a simultanément chargé les métadonnées des 50 partitions `__consumer_offsets`; les journaux montrent des opérations terminées après 23 052 à 23 144 ms, dont environ 23 secondes de scheduler. Les groupes Logstash ont signalé `NOT_COORDINATOR` et `The coordinator is loading`. Kafka n'a pas redémarré et aucun OOM n'a été constaté dans le contrôle antérieur. La configuration observée est un broker unique, alors que Spark local utilise `local[4]`; la saturation CPU et ces délais de scheduler sont compatibles avec les timeouts. Les éléments établissent la panne de disponibilité des métadonnées/offsets, mais ne permettent pas d'attribuer une cause matérielle unique (CPU hôte, stockage ou ordonnanceur Docker) sans métriques supplémentaires.
- Aucun code n'a été modifié pour masquer ces erreurs. Les volumes, checkpoints et index ont été conservés.

### Scénario synthétique contrôlé

Le script `scripts/controlled_pipeline_test.py` publie trois événements conformes au schéma du dépôt, avec IDs dédiés, même horodatage UTC, constantes normales et fréquence cardiaque normale (80), warning (115) et critical (140). Exécution du 10 décembre 2026 à 02:43:09.435 UTC, avec `run_id=20261210T-ALERTCHECK` :

| Cas | `event_id` | Partition / offset `vitals.raw` | Résultat vérifié |
|---|---|---:|---|
| Normal | `VS-FINAL-20261210T-ALERTCHECK-NORMAL` | 3 / 117665 | Accusé producteur Kafka. Le checkpoint d'agrégat et celui de sortie `alerts.raw` sont passés de l'offset 117665 à 117666 pour la partition 3, ce qui confirme la consommation de cet offset. MongoDB n'avait pas encore d'agrégat correspondant au contrôle direct qui a suivi. |
| WARNING (115 bpm) | `VS-FINAL-20261210T-ALERTCHECK-WARNING` | 1 / 134168 | Accusé producteur Kafka. Le checkpoint observé est resté à 134168; pas de confirmation de traitement Spark, alerte MongoDB ou document Elasticsearch. |
| CRITICAL (140 bpm) | `VS-FINAL-20261210T-ALERTCHECK-CRITICAL` | 2 / 208960 | Accusé producteur Kafka. Le checkpoint observé est resté à 208960; pas de confirmation de traitement Spark, alerte MongoDB ou document Elasticsearch. |

Le contrôle MongoDB a confirmé 0 alerte et 0 agrégat pour les trois IDs de patient. La recherche Elasticsearch `alerts-2026.12.10` n'a retourné aucun document du scénario au moment du contrôle. L'API `/auth/login` a dépassé son délai de réponse lors de la tentative de contrôle, tandis que `/health` avait répondu précédemment avec MongoDB connecté. Les checkpoints des sorties d'alertes `alerts_mongo_f7` et `alerts_kafka_f7` restaient au batch 5 et aux offsets `alerts.raw` 218/1/1; ils n'ont pas été modifiés manuellement. Le groupe Logstash n'a pas pu être relu de manière concluante après injection car la requête administrative Kafka a expiré. Aucun redémarrage ni rejeu avec checkpoint réinitialisé n'a été effectué.

### Angular, rôles et Kibana

Le dépôt associe les dashboards aux endpoints authentifiés MongoDB et affiche explicitement que les mesures sont synthétiques. Les contrôles précédents de rôles sont consignés à la section 15, mais aucune capture visuelle indépendante des cinq rôles n'a été produite dans ce contrôle. La page Angular n'a pas pu être chargée de façon concluante pendant la période de saturation. Les Lens Kibana et champs Elasticsearch étaient présents lors d'un contrôle antérieur; ce contrôle final ne confirme pas que les alertes du scénario sont disponibles aux visualisations. Les interfaces chef de bloc et autres rôles ne sont donc pas déclarées visuellement validées par cette exécution.

### Conclusion de validation

État final : **PIPELINE PARTIELLEMENT FONCTIONNEL**. L'entrée Kafka accepte les trois événements synthétiques; la progression Spark a été confirmée pour l'événement normal seulement. Les événements WARNING et CRITICAL ne sont pas confirmés dans Spark, MongoDB, Logstash, Elasticsearch ou Kibana. La propagation réelle bout en bout, la reprise sans doublon après redémarrage, l'exploitabilité des nouvelles alertes dans Kibana et la validation visuelle des cinq rôles restent à effectuer après stabilisation des délais Kafka/Spark. Ne pas présenter ces trois enregistrements synthétiques comme des données cliniques.

### Addendum du contrôle différé — 10 décembre 2026

Une nouvelle lecture du checkpoint d'agrégat après l'injection a observé le batch 9 et les offsets `vitals.raw` 134169 (partition 1) et 208961 (partition 2), contre 134168 et 208960 dans le batch précédent; avec l'offset normal 117666 en partition 3, cela confirme que les trois enregistrements ont fini par être consommés par cette branche source Spark. La collection `vitals_agg` ne contenait cependant toujours aucun document pour ces patients au contrôle différé. La branche distincte d'émission `alerts.raw` restait au batch 8; les checkpoints Mongo/Kafka des alertes restaient au batch 5. Ainsi, la progression source est confirmée pour les trois événements, mais la détection/routage WARNING et CRITICAL vers les sorties d'alertes ne l'est toujours pas.

Dans les journaux Logstash, les clients `logstash-0` et `logstash-1` reçoivent `UNKNOWN_MEMBER_ID` / « coordinator is not aware of this member », puis rejoignent à nouveau le groupe; le journal Kafka montre les générations 36 à 84 et l'état atteint ensuite les générations 153. `docker compose ps -a` ne montrait qu'un conteneur Logstash actif au moment de l'inspection, plus les conteneurs Spark de test arrêtés. Les deux clients sont cohérents avec `consumer_threads => 2`; aucun conteneur Logstash dupliqué actif n'a été prouvé. Le déclencheur système de l'oubli/rechargement du coordinateur reste à isoler, malgré la corrélation claire entre rechargement lent des offsets et expiration des membres.
