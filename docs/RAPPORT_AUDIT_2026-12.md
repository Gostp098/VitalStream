# VitalStream — rapport de revue technique (16 décembre 2026)

Ce rapport fait le point sur l'état d'une démonstration de type production, vérifiée de bout en bout. Chaque statut ci-dessous résulte d'un **test exécuté sur la stack Docker en marche**, jamais d'une lecture de code. Les preuves (sorties de scripts, réponses d'API, captures) sont citées ligne par ligne. Les scripts de test sont versionnés et rejouables (§ 9).

## 1. Synthèse

| Domaine | Avant la revue | Après |
|---|---|---|
| Démarrage après redémarrage du PC | Kafka, MongoDB, Elasticsearch, Kibana et Logstash arrêtés ; backend et Spark en boucle de redémarrage ; proxy `/api` en 502 | 9/9 services *healthy*, proxy résilient |
| Contrôles de bout en bout (11) | 7/11 | **11/11** |
| Contrôles RBAC réels (38) | — | **38/38** |
| Visualisations Kibana vides | 7 sur 12 | 0 |
| Tests automatisés | backend 13/13, Spark 12/12, Angular 2/2 | backend 13/13, Spark 12/12, Angular **7/7** |

La revue a mis au jour quatre défauts bloquants ou trompeurs, tous corrigés :
- Après un redémarrage de Docker, la stack ne repartait pas.
- **Les alertes de seuil critiques étaient masquées par les alertes Z-score** : une FC à 140 n'apparaissait ni dans MongoDB, ni dans Elasticsearch, ni dans l'interface.
- Le motif de rejet d'un JSON invalide envoyé en DLQ était erroné.
- Sept visualisations Kibana restaient vides.

L'interface Angular a aussi été harmonisée : charte graphique, logo et libellés en français.

## 2. Audit du démarrage

`docker compose up -d` a été lancé après un arrêt complet du PC, puis `docker compose ps` et les journaux de chaque service ont été examinés.

| Constat | Cause | Correction (commit `436b8d5`) |
|---|---|---|
| Kafka, MongoDB, Elasticsearch, Kibana et Logstash en `Exited (255)` | Pas de politique `restart` : seuls backend, Spark et frontend repartaient au réveil de Docker | `restart: unless-stopped` sur les 5 services |
| Backend `Restarting`, Spark en échec (`No resolvable bootstrap urls`) | Ces services redémarraient avant MongoDB et Kafka | Résolu par la ligne précédente (les healthchecks et `depends_on` existaient déjà) |
| `GET :4300/api/health` → 502 | nginx résolvait `backend` une seule fois, au démarrage, et gardait l'adresse IP d'un conteneur recréé | `resolver 127.0.0.11 valid=10s` avec un upstream en variable : l'adresse est résolue à chaque requête. Testé après `restart` et `--force-recreate` du backend : 200 |

Journaux après correction :
- **Kafka :** troncature automatique d'un segment de `__consumer_offsets` corrompu par l'arrêt brutal, sans perte fonctionnelle.
- **Spark :** les seules erreurs datent de la boucle de redémarrage, avant que Kafka soit prêt ; aucune depuis.
- **Kibana et MongoDB :** avertissements « sécurité désactivée », attendus en démonstration (§ 8).

## 3. Besoins fonctionnels

Les besoins sont repris de la § 2 du cahier des charges, complétés par l'API, le frontend, l'authentification et le RBAC. Ils sont testés principalement par `scripts/e2e_pipeline_check.py`, qui publie des événements ciblés pour un patient de test isolé `E2E-<horodatage>`, et par `scripts/rbac_check.py`.

| # | Besoin | Test réel | Statut | Preuve |
|---|---|---|---|---|
| R1 | Génération d'événements JSON | Simulateur, 20 patients pendant 15 s, contrôle par le validateur | ✅ Fonctionne | 300 événements, 13 champs requis présents, `event_id` uniques ; les 12 erreurs capteur injectées sont rejetées par le validateur ; vérité terrain écrite (11 épisodes avec `--episode-rate 0.05`) |
| R2 | Ingestion Kafka `vitals.raw` | Publication de 56 messages, relus sur le topic | ✅ | `messages_publies: 56, lus_sur_vitals.raw: 56` |
| R3/R4 | Validation et DLQ avec motif | Un événement par motif de rejet (6) | ✅ après correction | Les 6 motifs sont reçus sur `vitals.dlq` avec l'événement original. Avant correction, un JSON tronqué sortait avec le motif `missing_or_invalid_required_field` |
| R5 | Déduplication par `event_id` | 45 événements uniques et 5 doublons exacts | ✅ | `event_count` maximal d'une fenêtre de 1 min = 45 |
| R6 | Fenêtres de 1 et 5 min | Lecture de `vitals_agg` pour le patient de test | ✅ | Les deux tailles de fenêtre sont présentes : 13 documents, `avg/min/max`, `event_count` |
| R6 | Alerte par seuil | FC 140 > 130 | ✅ après correction | `heart_rate_threshold`, CRITICAL, `source: rule`. Avant correction : **0 alerte** (masquée, voir § 7) |
| R6 | Alerte Z-score | 40 mesures à 75 ± 2, puis un pic à 105 (sous le seuil de 110) | ✅ | `zscore_anomaly` CRITICAL à 105 ; aucune alerte de seuil à 105 |
| R6 | Anti-rafale (300 s) | 4 dépassements à 140 en 2 s | ✅ après correction | 4 alertes sur `alerts.raw`, **1** dans MongoDB (avant : 0) |
| R7 | Persistance MongoDB | Interrogation de `alerts` et `vitals_agg` | ✅ | Upsert sur la clé naturelle |
| R7 | Kafka → Logstash → Elasticsearch | Topic `alerts`, puis recherche dans `alerts-*` et `vitals-agg-*` | ✅ | Index journalier `alerts-2026.12.16`, `_id` SHA-256 déterministe, 13 agrégats indexés |
| R7 | Dashboards Kibana | Comptage via le proxy console de Kibana, plus capture des 4 dashboards | ✅ après correction | Les 4 dashboards affichent tous leurs panneaux ([captures](evidence/e2e/)). Avant correction, 7 visualisations Lens sur 12 restaient vides |
| R8 | API FastAPI | 38 contrôles par rôle (§ 4) | ✅ | Comptes exacts par rapport à MongoDB |
| R8 | Frontend Angular | Connexion, puis 5 pages sur desktop et mobile ; sonde de délai | ✅ | [Captures](evidence/design/apres/) ; alerte visible dans Angular 8,8 s après publication |
| — | Authentification par session | Cookie, déconnexion, révocation, CSRF, origine | ✅ | `HttpOnly; Max-Age=28800; SameSite=lax` ; cookie rejeté après déconnexion (401) ; session révoquée quand le périmètre change |
| — | RBAC par rôle et périmètre | § 4 | ✅ | 0 fuite |
| — | Inscription publique | `POST /auth/register` puis connexion | ✅ | Compte `physician` inactif sans périmètre ; connexion refusée (403) |

Statut partiel : le chef de bloc n'a aucune donnée, car aucun patient n'est rattaché à `bloc_operatoire` dans le référentiel. C'est conforme au cahier des charges (§ 14), mais la démonstration de ce rôle reste vide.

## 4. Validation par rôle (RBAC)

Script : `scripts/rbac_check.py`, résultat 38/38. Il crée des comptes de test `e2e.*@vitalstream.demo` (ou les réaligne s'ils existent) via l'API admin, puis se connecte avec chacun. La vérité est **recalculée en Python** à partir des collections MongoDB, indépendamment des filtres du backend.

| Compte de test | Rôle et périmètre | Patients (API / attendu) | Alertes ouvertes | Critiques | Fuites | Routes admin |
|---|---|---|---|---|---|---|
| admin | `admin`, global | 5000 / 5000 | 1855 / 1855 | 476 / 476 | 0 | autorisées (200) |
| chef_medical | `chief_physician`, cardiologie | 5000 / 5000 | 1855 / 1855 | 476 / 476 | 0 | 403 ×4 |
| chef_bloc | `operating_room_lead`, bloc_operatoire | 0 / 0 | 0 / 0 | 0 / 0 | 0 | 403 ×4 |
| medecin_patients | `physician`, 2 patients (cardiologie + réanimation) | 2 / 2 | 51 / 51 | 6 / 6 | 0 | 403 ×4 |
| medecin_service_et_patients | `physician`, cardiologie ∩ les 2 mêmes patients | 1 / 1 | 24 / 24 | 4 / 4 | 0 | 403 ×4 |
| infirmier | `nurse`, urgences + pédiatrie | 2000 / 2000 | 682 / 682 | 189 / 189 | 0 | 403 ×4 |
| infirmier_sans_perimetre | `nurse`, aucun | 0 / 0 | 0 / 0 | 0 / 0 | 0 | 403 ×4 |
| medecin_inactif | `physician` inactif | connexion refusée (403) | | | | |

Les « routes admin » testées sont `GET /users`, `GET /departments`, `POST /users` (création d'un administrateur) et `PATCH /users/<soi>` (`role=admin`). « Fuites » désigne le nombre de lignes hors périmètre dans `/patients`, `/dashboard/alerts`, `/dashboard/vitals` et dans les alertes récentes de `/dashboard/overview`.

Cas limites testés, tous conformes :
- **Sans cookie :** 401 sur les 6 routes de données. **Cookie forgé :** 401.
- **Paramètres ajoutés** (`?ward=reanimation&patient_id=…` pour l'infirmier) : ignorés, le périmètre reste urgences et pédiatrie.
- **Paramètre `limit` :** borné (alertes ≤ 500, agrégats ≤ 1000 ; une valeur négative donne 1 résultat).
- **POST sans en-tête CSRF :** 403. **Origine étrangère :** 403. **CORS** depuis une origine étrangère : aucun en-tête `Access-Control-Allow-Origin`.
- **Cookie réutilisé après déconnexion :** 401. **Périmètre modifié par l'admin :** la session ouverte est révoquée (200 → 401).
- **Injection NoSQL au login** (`{"$ne": null}`) : 422. **Mauvais mot de passe et compte inconnu :** même réponse 401 générique, sans énumération de comptes.
- **Mot de passe de moins de 12 caractères :** 422.
- **Via le proxy nginx (4300/api) :** même périmètre que l'accès direct.
- **Interface, rôle infirmier :** pas d'entrée « Utilisateurs » dans le menu ; l'URL `/admin/users` redirige vers le tableau de bord ; compteurs identiques à l'API.

Point à trancher : le **chef médical a un accès global** même si des services lui sont attribués. C'est ce que prévoient le code et la section RBAC du cahier des charges, mais le tableau des rôles disait l'inverse. Le tableau a été aligné sur le comportement réel. Si le périmètre doit être limité aux services attribués, il faut modifier `scoped_filter`, ce qui est une décision fonctionnelle.

## 5. Scénario de bout en bout et délais observés

Scénario rejoué par `scripts/e2e_pipeline_check.py` : 6 événements invalides, 40 mesures de base avec 5 doublons, un pic Z-score, puis 4 dépassements de seuil. En parallèle, `scripts/ui_alert_latency.mjs` recharge la page Alertes dans un navigateur headless.

| Étape (depuis la publication de l'événement critique) | Exécution 1 | Exécution 2 |
|---|---:|---:|
| Spark : alerte publiée sur `alerts.raw` | 2,1 s | 5,7 s |
| MongoDB : alerte écrite (après anti-rafale) | 4,4 s | 8,0 s |
| Kafka : alerte filtrée sur `alerts` | 5,1 s | 8,8 s |
| Elasticsearch : alerte indexée | 6,2 s | 9,1 s |
| Kibana : alerte interrogeable | 6,3 s | 9,2 s |
| API FastAPI : alerte servie | ≤ 6,3 s ¹ | ≤ 9,2 s ¹ |
| Angular : ligne « Critique · Seuil » visible | — | 8,8 s ² |
| Événement invalide → `vitals.dlq` | 4,9 s | 7,2 s |

¹ L'API lit MongoDB. Son délai réel est celui de MongoDB, mais la sonde ne l'interroge qu'après Kibana : la valeur mesurée est une borne haute.

² L'interface ne se rafraîchit pas seule. Ce délai inclut le cycle de rechargement de la sonde.

Lecture des résultats :
- Les deux exécutions encadrent la variabilité due au déclencheur Spark de 2 s et au micro-batch suivant.
- La mesure de charge (`benchmarks/RESULTS.md`, 50 patients) donnait un p50 de 6,2 s jusqu'à MongoDB et de 7,2 s jusqu'à Elasticsearch, ce qui est cohérent.
- L'objectif « alerte visible en moins de 10 s » est tenu sur les deux exécutions.

## 6. Qualité d'interface

Captures avant/après, en desktop (1440 px) et mobile (390 px), produites par `scripts/ui_screenshots.mjs` : [avant](evidence/design/avant/) · [après](evidence/design/apres/).

| Page | Avant | Après |
|---|---|---|
| Connexion | ![avant](evidence/design/avant/desktop-login.png) | ![après](evidence/design/apres/desktop-login.png) |
| Tableau de bord | ![avant](evidence/design/avant/desktop-dashboard.png) | ![après](evidence/design/apres/desktop-dashboard.png) |
| Alertes (mobile) | ![avant](evidence/design/avant/mobile-alerts.png) | ![après](evidence/design/apres/mobile-alerts.png) |

Constats avant la revue :
- **Styles :** chaque page redéfinissait ses propres styles, avec deux bleus différents (`#1466d7` et `#2563eb`). Le bandeau d'erreur n'avait pas de style sur Patients et Alertes, et les gravités n'étaient pas colorées dans le tableau de bord.
- **Valeurs brutes :** `heart_rate`, `CRITICAL`, `2026-12-16T13:40:05.846Z`.
- **Libellés :** en anglais (« Dashboard », « System Online », « All »).
- **Identité :** le logo comme les icônes de menu se résumaient à une lettre ; l'onglet du navigateur s'intitulait « Frontend » (`lang="en"`).
- **Mobile :** le champ de recherche gardait le style natif et les cartes de synthèse occupaient un écran entier.

Changements (commit `4d752bf`) :
- **Tokens de design** dans `frontend/src/styles.scss` : palette marque, neutres et couleurs sémantiques réservées aux états cliniques, rayons, espacements, typographie Inter avec repli système, focus visible. Les styles dupliqués des pages ont été supprimés ; les classes partagées (`panel`, `summary-card`, `status-pill`, `notice`, `table-wrap`…) sont définies une seule fois.
- **Logo VitalStream en SVG** : un tracé ECG sur un carré en dégradé bleu vers sarcelle, avec le nom à côté. On le retrouve dans `frontend/public/logo.svg`, `favicon.svg` et le composant `app-logo`. Il est affiché dans la barre latérale et sur les pages de connexion et d'inscription.
- **Français** : libellés des mesures, gravités, services et sources (`LabelPipe`), locale `fr-FR` (`36,8`, `1 855`, `16/12/2026 13:40:05`), unités affichées, horodatages explicitement en UTC.
- **Lisibilité clinique** : les valeurs hors seuils sont colorées selon `config/thresholds.yaml` (testé par `label.pipe.spec.ts`). Une colonne « Détection » (Seuil / Z-score) est ajoutée, et la gravité occupe la première colonne des tableaux d'alertes.
- **Responsive** : sous 860 px, la navigation devient une barre compacte défilante avec des libellés courts, les cartes de synthèse se placent en ligne et les filtres prennent toute la largeur. Aucun débordement horizontal de page, ni sur desktop ni sur mobile (mesuré par le script de captures).

## 7. Défauts corrigés

| Commit | Défaut | Correction |
|---|---|---|
| `436b8d5` | La stack ne redémarrait pas après un arrêt de Docker ; `/api` répondait 502 après la recréation du backend | `restart: unless-stopped` ; résolution DNS dynamique dans nginx (`frontend/docker/nginx.conf`) |
| `f266745` | **Anti-rafale** groupé par (patient, métrique, gravité) : une alerte Z-score CRITICAL ouvrait une fenêtre de 300 s qui masquait l'alerte **de seuil** CRITICAL de la même métrique | La source fait partie de la clé (`spark-jobs/streaming_app.py`). Nouveau checkpoint `alerts_storm_by_source`, la clé d'état ayant changé |
| `f266745` | Un JSON tronqué partait en DLQ avec le motif `missing_or_invalid_required_field` : `from_json` en mode PERMISSIVE ne renvoie pas `null` | La syntaxe est testée par `get_json_object(json, '$')` et le texte doit commencer par `{` |
| `d8f8f1a` | 7 visualisations Lens vides : le script de clonage renommait les UUID dans les valeurs mais pas dans les clés | Script de clonage corrigé ; `scripts/repair_lens_layers.py` répare les objets existants (idempotent, réécriture par `POST overwrite`, car `PUT` fusionne et garde l'ancienne couche). Libellés d'axes hérités du modèle corrigés ; `export/` réexporté |
| `4d752bf` | Incohérences d'interface (§ 6) | Charte unifiée, logo, libellés |
| docs | Le cahier des charges affirmait que le frontend utilisait des fixtures statiques et Chart.js, et donnait un périmètre faux pour le chef médical | Sections 8 et rôles alignées sur le comportement testé |

Effet de bord à connaître : après le correctif de l'anti-rafale, Spark a rejoué l'historique conservé de `alerts.raw` (17 747 messages, rétention 7 jours) avec la nouvelle clé.
- Les alertes de seuil jusque-là masquées ont été **ajoutées a posteriori** dans MongoDB et Elasticsearch : les alertes `rule` passent de 638 à 731, en comptant les quelques alertes des tests.
- Aucune donnée n'a été supprimée.
- Ces alertes rejouées expliquent le pic de « Processing Latency » d'environ 400 s visible le 16/12 vers 13:30 sur le dashboard 04 : la latence est calculée par rapport à l'horodatage de l'événement d'origine.

## 8. Limites restantes

**Sécurité (démonstration uniquement)**
- Kafka, MongoDB, Elasticsearch et **Kibana n'ont aucune authentification**, et leurs ports sont publiés sur l'hôte. Le RBAC ne protège donc que l'API et Angular : quiconque accède au port 5601 voit toutes les alertes. Pour une exposition réelle, il faudrait activer la sécurité X-Pack, une authentification MongoDB et Kafka (SASL), et ne pas publier ces ports.
- Pas de limitation des tentatives de connexion, ni de récupération de mot de passe, ni de journal d'audit.
- `/docs` et `/openapi.json` sont publics.
- Un administrateur peut se désactiver lui-même.

**Fonctionnel**
- Les listes sont tronquées (patients : 200 dans l'interface, 500 au maximum par l'API), sans pagination. Exemple : l'infirmier voit 2 000 patients dans son périmètre, mais la liste n'en montre que 200, tous en pédiatrie à cause de l'ordre de tri.
- Aucun rafraîchissement automatique des écrans.
- Le chef de bloc n'a aucune donnée (pas de service `bloc_operatoire` dans le référentiel des patients).
- Les seuils de coloration de l'interface sont une copie de `config/thresholds.yaml` (`frontend/src/app/shared/pipes/label.pipe.ts`). Ils doivent être mis à jour ensemble ; on pourrait les exposer par l'API.
- Il n'y a pas d'acquittement des alertes : `status` reste à `open`.

**Exploitation**
- `ng build` (@angular/build 21.2, esbuild 0.28) ne rend pas la main après un build réussi. `frontend/docker/ng-build.mjs` contourne le problème.
- L'API HTTP de Logstash renvoie une réponse vide ; le healthcheck se limite à un test du port TCP.
- **Données de test laissées en place** (à supprimer seulement sur décision) :
  - 8 comptes `e2e.*@vitalstream.demo`, dont `e2e.inscription` (inactif) ;
  - les patients de test `E2E-*` : 9 alertes et 39 agrégats ;
  - les services créés via l'API ;
  - l'ancien checkpoint `alerts`, et ceux en v3 et antérieurs, dans le volume `vitalstream_spark_chks`.
- `exports/kibana_vitalstream.ndjson` est un doublon obsolète de `export/` et contient encore les Lens cassés.
- Kibana affiche des bandeaux « usage collection » et « security » sans impact.

## 9. Reproduire les vérifications

```bash
docker compose up -d                                   # 9 services healthy (kafka-init se termine en 0)
.venv/Scripts/python -I scripts/e2e_pipeline_check.py --out benchmarks/results/e2e.json    # 11 contrôles + délais
.venv/Scripts/python -I scripts/rbac_check.py --out benchmarks/results/rbac.json           # 38 contrôles RBAC
.venv/Scripts/python -I scripts/repair_lens_layers.py --dry-run                            # 0 Lens à réparer
VS_EMAIL=… VS_PASSWORD=… node scripts/ui_screenshots.mjs "<chemin msedge/chrome>" docs/evidence/design/apres
VS_EMAIL=… VS_PASSWORD=… node scripts/ui_alert_latency.mjs "<chemin msedge/chrome>" 240     # lancer juste avant e2e
```

Prérequis : `.env` contient `VITALSTREAM_ADMIN_EMAIL`, `VITALSTREAM_ADMIN_PASSWORD` et `VITALSTREAM_E2E_PASSWORD`. Ce fichier n'est pas versionné.
