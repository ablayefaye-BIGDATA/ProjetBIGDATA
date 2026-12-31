# GRADING - Groupe N - Thème T4

## Accès

Identifiants réels : **annexe confidentielle du rapport**, jamais dans Git. Le compte `correcteur` Metabase est provisionné par `infra/metabase/provision_correcteur.py` ; le compte `correcteur` Airflow est provisionné dans `infra/airflow/compose.yml`. Le compte `correcteur` Kafka utilise SASL/SCRAM-SHA-256 avec ACL `READ`/`DESCRIBE` sur `datapulse_events`, sans `WRITE` ; le compte `correcteur` HDFS a un ACL récursif `r-x`, sans `WRITE`, sur `/datalake` ; le compte `correcteur` MongoDB a le rôle `read` sur `datapulse`. Le mot de passe Kafka est `KAFKA_CORRECTEUR_PASSWORD`, celui Mongo `MONGO_CORRECTEUR_PASSWORD`, et les accès proxy sont `PROXY_ADMIN_PASSWORD` / `PROXY_CORRECTEUR_PASSWORD`. La plateforme est déployée sur le VPS `2.31.1.163` en HTTP (ports publics 8081, 8082, 8083, 8084, 8088) ; les identifiants restent dans l'annexe confidentielle. Le domaine/HTTPS et l'authentification Kerberos/TLS Kafka/HDFS restent à mettre en place.

| Interface | URL locale | URL déployée (VPS `2.31.1.163`) | Compte | Rubriques |
|---|---|---|---|---|
| Tableau de bord Metabase | http://localhost:8088/dashboard/2 (proxy) ; http://localhost:3000 (direct) | http://2.31.1.163:8088/dashboard/2 (proxy ; port 3000 non exposé) | `correcteur`, lecture seule ; `admin` pour provisionner | R6, R9 ; R7, R8 serving/orchestration en amont |
| Vue live 60 s | http://localhost:8088/dashboard-live?src=/dashboard | http://2.31.1.163:8088/dashboard-live?src=/dashboard | `correcteur`, lecture seule | R9 |
| Airflow | http://localhost:8081 | http://2.31.1.163:8081 | `correcteur`, Viewer ; `admin` pour exploiter | R2, R8 |
| Kafka UI (Kafdrop) | http://localhost:8084 (proxy `admin`) ; http://localhost:9000 (direct local) | http://2.31.1.163:8084 (proxy `basic_auth`) ; port 9000 non exposé | `admin`, Kafdrop ; `correcteur`, lecture seule Kafka sur `kafka:9094`, pas Kafdrop admin ; Kafdrop reste sur le listener interne protégé par Caddy | R3 |
| Spark | http://localhost:8082 (proxy authentifié) ; http://localhost:8080 (direct local) | http://2.31.1.163:8082 (proxy `basic_auth`) ; port 8080 non exposé | `admin` / `correcteur`, accès proxy ; pas de lecture seule backend Spark ; ne pas exposer sans contrôle | R5 |
| HDFS | http://localhost:8083 (proxy authentifié) ; http://localhost:9870 (direct local) | http://2.31.1.163:8083 (proxy `basic_auth`) ; port 9870 non exposé | `correcteur`, lecture seule via ACL ; `admin` pour exploiter ; authentification web Caddy ; Kerberos/Ranger requis en production | R2, R4 |
| MongoDB | `mongodb://localhost:27017` | non exposé (port 27017 lié à `127.0.0.1` sur le VPS) ; Metabase serveur utilise `mongo:27017` | `root` restreint ; `correcteur`, lecture seule `datapulse` (utilisé par Metabase) | R7, R9 |
| API (bonus, non implémentée) | http://localhost:8000/api/health | non déployée | `correcteur` ; route `/health` à créer | Bonus |

Le proxy Caddy (`infra/proxy`) écoute en HTTP sur le port `8088` (`127.0.0.1:8088` en local, `http://2.31.1.163:8088` sur le VPS), sert `/dashboard-live`, route `/dashboard*` vers Metabase et remplace `X-Frame-Options` par `frame-ancestors 'self'` (en-tête HTTP CSP `frame-ancestors 'self'`). Les interfaces sans authentification backend sont protégées par `basic_auth` (`admin` / `correcteur`, hashes générés au démarrage) derrière Caddy ; Kafdrop expose la clé `admin`, tandis que `correcteur` Kafka est un principal SASL/SCRAM read-only, pas un utilisateur Kafdrop read-only.

HTTPS local testé avec certificat interne Caddy : `https://localhost:8443` (tableau de bord + vue live), `https://localhost:8444` (Spark), `https://localhost:8445` (HDFS), `https://localhost:8446` (Kafka), avec `curl -k` ou la CA locale Caddy ; les ports HTTP locaux restent liés à `127.0.0.1`. Non testé avec un domaine réel. **Production** : `docker compose -f docker-compose.yml -f infra/proxy/compose.prod.yml up -d`, `DOMAIN`, `ACME_EMAIL`, DNS `<domaine>`, `airflow.<domaine>`, `kafka.<domaine>`, `spark.<domaine>`, `hdfs.<domaine>`, ports 80/443, `CADDY_MODE=prod`. Sans domaine, DNS et ports publics valides, aucun certificat ACME/production n'est revendiqué. Le déploiement actuel sur le VPS `2.31.1.163` est en HTTP simple sur les ports 8081, 8082, 8083, 8084 et 8088 (sans domaine ni TLS).

Limites honnêtes : Kafka `SASL_PLAINTEXT` + ACL `correcteur` est une démonstration locale ; production exige `SASL_SSL`/mTLS, suppression du listener `PLAINTEXT`, `super.users` minimal, TLS, ACLs sur les groupes/topic patterns et non-exposition de Kafdrop. Le listener PLAINTEXT local reste réservé aux services internes ; Kafdrop proxifié utilise ce listener en admin local, il ne prouve pas le confinement `correcteur`. HDFS reste en **authentification simple + ACL** ; `HADOOP_USER_NAME=correcteur` peut être usurpé par un client local, et `correcteur` web n'est pas imposé pour les opérations admin. Production HDFS exige Kerberos/KDC ou Knox/Ranger, TLS, permissions, ownership et contrôle réseau. Spark n'a pas d'autorisation lecture seule backend derrière le `basic_auth`.

## État réel du livrable

- **Fait** : `verify.sh`, `GRADING.md`.
- **Fait** : script reproductible `infra/metabase/provision_dashboard.py`.
- **Fait** : dashboard Metabase MongoDB à 8 indicateurs (4 scalaires, 4 tableaux), export sanitisé `dashboard/datapulse_t4_metabase_dashboard.json`, sans créateur ni email.
- **Fait** : vue `dashboard/live.html`, rechargement automatique toutes les 60 secondes, CSP et allowlist `/dashboard`.
- **Fait** : service producer Kafka `infra/ingestion` (image Python 3.11 + `kafka-python`), service one-shot `kafka-init` qui crée `datapulse_events` avec 3 partitions, producer permanent `restart: unless-stopped` à 20 événements/s par défaut.
- **Fait** : proxy Caddy `infra/proxy` sur le port `8088` (`127.0.0.1:8088` en local, `http://2.31.1.163:8088` sur le VPS), vue live `/dashboard-live`, proxy Metabase, suppression de `X-Frame-Options` et `Content-Security-Policy` de Metabase remplacée par `frame-ancestors 'self'`.
- **Fait** : déploiement sur le VPS `2.31.1.163` (`/opt/datapulse`) : ports publics 8088 (Metabase + vue live via Caddy), 8081 (Airflow), 8082 (Spark), 8083 (HDFS), 8084 (Kafdrop) ; ports directs 3000, 8080, 9000, 9870, 27017, 8443–8446 liés à `127.0.0.1` ; `verify.sh` vert.
- **Fait** : compte `correcteur` Metabase en lecture seule via `infra/metabase/provision_correcteur.py` : groupe All Users passé en lecture, création d'utilisateur, aucune élévation administrateur.
- **Testé** : provisionnement Metabase testé sur instance temporaire vierge : 8 cartes, requêtes MongoDB validées sur 43 documents de test (scalaires + multi-lignes par catégorie/heure) ; re-provisionnement testé, une carte non gérée est conservée.
- **Testé** : producer réel : topic `datapulse_events` à 3 partitions, 20 événements/s, 0 erreur ; `verify.sh` lit un message par partition et masque `session_id`/`customer_id` en `[REDACTED]`.
- **Testé** : `verify.sh`, `bash -n`, **Shellcheck**, `docker compose config`, exécution réelle locale avec producer et proxy ; timeout `999` plafonné à `110` ; document serving frais testé séparément (`SERVING_LATEST_VALUE=123.45`, `SERVING_FRESH=true`) mais la collection réelle est encore vide.
- **Testé** : compte `correcteur` : dashboard lisible (`CORRECTEUR_DASHBOARD_READ=OK`), écriture refusée (`CORRECTEUR_WRITE_BLOCKED=OK`), `can_write=false`, non administrateur. Proxy : `/dashboard/2` sans `X-Frame-Options`, CSP `frame-ancestors 'self'` ; `/dashboard-live` répond en 200.
- **Testé** : environnement propre Linux Python 3.11 + Java 17, `pip install -r requirements-dev.txt`, `pytest tests/` : **71 passed in 99.05s** ; `docker stats` local : environ **4,3 GiB** au total, sous le budget de 11 Go.
- **Fait** : DAG `datapulse_daily` (`airflow/dags/datapulse_daily.py`) : `download_olist` → `bronze_olist` → `synth_history` → `bronze_synth` → `silver` → `quality_controls` → `gold` → `quality_gold` → `serving_batch` → `streaming_health`, retries, `catchup=False`, `max_active_runs=1`, `@daily`, `replicas=8`, `max_quarantine_ratio=0.10`, `max_quarantine_rate=0.01`, `max_age_hours=24`, `streaming_freshness_seconds=300`. Tâches Spark exécutées par `docker exec spark-master` grâce au socket Docker monté uniquement dans `airflow-scheduler`, `DOCKER_GID=$(stat -c '%g' /var/run/docker.sock)`, accès root-équivalent à remplacer par un worker Spark/cluster ou un socket proxy restreint en production ; `airflow-init` / `airflow-webserver` n'ont pas le socket, DAGs montés en lecture seule ; l'image `infra/airflow/Dockerfile` installe le client Docker. `schedule` est actif par défaut (`is_paused_upon_creation=False`).
- **Fait** : contrôles qualité bloquants `spark/batch/quality_checks.py` (une seule implémentation, `--layer silver` via la tâche `quality_controls`, `--layer gold` via `quality_gold`) : tables requises + volumes, clés non nulles/uniques, `order_item_id`, prix/freight/paiements non négatifs et prix `price` positif, notes 1-5, orphelins commande/client/produit/vendeur, quarantaine bornée, sortie `QUALITY_STATUS=OK` / `QUALITY_STATUS=FAILED`. `gold`, `quality_gold` et `serving_batch` sont chaînés ; `streaming_health` vérifie le conteneur et la fraîcheur des sept indicateurs temps réel.
- **Testé** : `71 passed in 99.05s` après modifications (Python 3.11 + Java 17 + PySpark), dont les 6 tests serving ; contrôle QC synthétique valide, DAG parsing/rendering, compilation Python 3.8 Spark, `docker compose config`, Caddy local/production syntax + local HTTP/HTTPS + `basic_auth`, Kafka `DESCRIBE`/`READ` + `WRITE_BLOCKED`, HDFS `READ` + `WRITE_BLOCKED`, Mongo `READ` + `WRITE_BLOCKED`. **Run réel local complet `datapulse_daily` exécuté avec succès** le 2026-12-11 pour la date logique 2026-12-09 (toutes les tâches en `success`, après correction du paquet Iceberg dans `--packages` du loader : `--packages` remplace `spark.jars.packages` de `spark-defaults.conf`, le runtime Iceberg doit donc être réinclure avec le connecteur MongoDB) ; production HTTPS/domaine reste non déployé.
- **Pas encore testé en exécution réelle** : déploiement HTTPS/domaine réel, Kerberos/TLS Kafka/HDFS production, rapport et vidéo. Le run local complet `datapulse_daily` (2026-12-09), le streaming continu (7 indicateurs temps réel frais) et le chargement serving batch (44 documents) ont été exécutés et validés localement.

## Commandes de vérification

Charger les variables locales (Git Bash) :

```bash
set -a
. ./.env
set +a
```

PowerShell équivalent, sans afficher les valeurs :

```powershell
Get-Content .env | ForEach-Object {
  if ($_ -match '^([A-Za-z_][A-Za-z0-9_]*)=(.*)$') {
    Set-Item "Env:$($matches[1])" $matches[2]
  }
}
```

Démarrer la plateforme, le topic et le producer :

```bash
cp .env.example .env   # première installation seulement
docker compose up -d   # démarre kafka-init puis producer, proxy inclus
docker compose ps
./verify.sh
```

Le topic est créé par `kafka-init` avec 3 partitions :

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
  --describe --topic datapulse_events
docker logs producer --tail 20
```

Provisionner le tableau de bord après création de `datapulse.indicateurs` :

```bash
python infra/metabase/provision_dashboard.py
```

Le script lit `METABASE_URL`, `METABASE_ADMIN_EMAIL`, `METABASE_ADMIN_PASSWORD`, `MONGO_METABASE_*` (ou `MONGO_CORRECTEUR_*`), `MONGO_AUTHDB` et `SERVING_*` depuis l'environnement ; il ne retombe jamais sur le compte root MongoDB. Il refuse une URL `http://` hors `localhost`/`127.0.0.1`/`::1` ; la production doit être en HTTPS. Il masque les secrets et emails dans ses erreurs, conserve les cartes non gérées lors d'un re-provisionnement et échoue si le dashboard final ne contient pas exactement 8 cartes gérées.

Provisionner le compte `correcteur` Metabase en lecture seule :

```bash
python infra/metabase/provision_correcteur.py
```

Le script exige `METABASE_CORRECTEUR_EMAIL` et `METABASE_CORRECTEUR_PASSWORD` ; il refuse toute valeur par défaut. Il passe le groupe All Users en lecture, crée l'utilisateur, vérifie la lecture du dashboard et vérifie que `PUT /api/dashboard/{id}` est refusé en 403. Le mot de passe local est dans `.env` (gitignoré) et doit être recopié dans l'annexe confidentielle, jamais dans Git.

Provisionnement automatique des comptes correcteur infrastructure :
- Kafka : `kafka-acl-init` crée `correcteur` (`KAFKA_CORRECTEUR_USER`, `KAFKA_CORRECTEUR_PASSWORD`) en SCRAM-SHA-256 et pose `READ` + `DESCRIBE` sur `$KAFKA_TOPIC`, `READ` sur le groupe `correcteur`; aucun `WRITE`. Le client SASL utilise `security.protocol=SASL_PLAINTEXT`, `sasl.mechanism=SCRAM-SHA-256`, `sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="correcteur" password="<annexe-confidentielle>";`, listener `kafka:9094`. Kafdrop reste un outil `admin`, non read-only `correcteur`.
- HDFS : `hdfs-acl-init` applique `user:correcteur:r-x` récursivement et `default:user:correcteur:r-x` sur `/datalake`, `/datalake/bronze`, `/datalake/warehouse`. `dfs.permissions.enabled=true`. `correcteur` n'a pas `WRITE`; `HDFS_CORRECTEUR_USER` permet de renommer le principal. HDFS reste en authentification simple locale, pas Kerberos.
- MongoDB : `mongo-init` crée/met à jour `MONGO_CORRECTEUR_USER` (`correcteur`) avec le rôle `read` sur `MONGO_CORRECTEUR_DB` (`datapulse`), mot de passe `MONGO_CORRECTEUR_PASSWORD`; aucune écriture. Connexion locale : `mongodb://correcteur:<annexe-confidentielle>@localhost:27017/datapulse?authSource=datapulse`.

Charger `.env`, puis tester sans imprimer les secrets. `infra/kafka/test_correcteur.sh` vérifie `KAFKA_CORRECTEUR_DESCRIBE=OK`, `KAFKA_CORRECTEUR_READ_ALLOWED`, `KAFKA_CORRECTEUR_WRITE_BLOCKED=OK`. `infra/mongo/init/check_correcteur.js` vérifie lecture + `MONGO_WRITE_BLOCKED=OK`. HDFS test : `hdfs dfs -ls` en lecture puis `hdfs dfs -touchz /datalake/.acl-denied` doit échouer pour `correcteur`.

```bash
# Kafka
docker cp infra/kafka/test_correcteur.sh kafka:/tmp/test_correcteur.sh
docker exec kafka sh /tmp/test_correcteur.sh "${KAFKA_CORRECTEUR_USER:-correcteur}" "$KAFKA_CORRECTEUR_PASSWORD" "${KAFKA_TOPIC:-datapulse_events}"
docker exec kafka rm -f /tmp/test_correcteur.sh

# HDFS
docker exec -e HADOOP_USER_NAME="${HDFS_CORRECTEUR_USER:-correcteur}" namenode hdfs dfs -ls /datalake
docker exec -e HADOOP_USER_NAME="${HDFS_CORRECTEUR_USER:-correcteur}" namenode hdfs dfs -touchz /datalake/.acl-denied  # doit échouer
docker exec -e HADOOP_USER_NAME=spark namenode hdfs dfs -getfacl -R /datalake

# MongoDB
docker cp infra/mongo/init/check_correcteur.js mongo:/tmp/check_correcteur.js
docker exec mongo mongosh --quiet --host 127.0.0.1 \
  --username "${MONGO_CORRECTEUR_USER:-correcteur}" \
  --password "$MONGO_CORRECTEUR_PASSWORD" \
  --authenticationDatabase "${MONGO_CORRECTEUR_DB:-datapulse}" \
  /tmp/check_correcteur.js
docker exec mongo rm -f /tmp/check_correcteur.js
```

Test proxy : `401` sans identifiants, `200` avec `admin` ou `correcteur` (mot de passe `PROXY_*_PASSWORD`, lire `.env`, ne pas le coller dans les logs). En local comme sur le VPS, les ports directs (3000, 8080, 9000, 9870, 27017) restent liés à `127.0.0.1`.

Lancer les tests dans l'environnement conforme Python 3.11 + Java 17 (ou `make test-docker`) :

```bash
docker run --rm --user root -v "${PWD}:/work" -w /work python:3.11-slim bash -lc \
  "apt-get update -qq && apt-get install -y -qq default-jre-headless >/dev/null && \
   pip install -q pytest 'pyspark==3.5.3' && python -m pytest tests/ -q"
```

### Tester la partie Ablaye en 5 minutes

1. `docker compose up -d` puis `docker compose ps` : `kafka`, `producer`, `metabase`, `proxy` doivent être `Up`.
2. `docker exec kafka ... --describe --topic datapulse_events` : `PartitionCount: 3` et des offsets qui augmentent.
3. `./verify.sh` : attendre `KAFKA_STATUS=TOPIC_EXISTS`, `KAFKA_LAST_MESSAGE_STATUS=OK`, `[REDACTED]` sur `session_id`/`customer_id`, et `VERIFY_DURATION_SECONDS < 110`.
4. Ouvrir `http://localhost:8088/dashboard-live?src=/dashboard` (sur le VPS : `http://2.31.1.163:8088/dashboard-live?src=/dashboard`) : la vue live doit afficher Metabase sans erreur `X-Frame-Options` ; ouvrir `http://localhost:8088/dashboard/2` (sur le VPS : `http://2.31.1.163:8088/dashboard/2`).
5. Se connecter avec le compte `correcteur` : dashboard visible, aucune modification possible. Le dashboard est vide tant que le serving `datapulse.indicateurs` de Mouhamed n'est pas alimenté ; `SERVING_DOCUMENT_COUNT=0` est donc normal à ce stade.

Variables utiles, sans mettre leurs valeurs réelles dans Git :

```text
METABASE_URL=http://localhost:3000
METABASE_ADMIN_EMAIL=<email-admin>
METABASE_ADMIN_PASSWORD=<annexe-confidentielle>
METABASE_CORRECTEUR_EMAIL=<email-correcteur>
METABASE_CORRECTEUR_PASSWORD=<annexe-confidentielle>
METABASE_DATABASE_NAME=DataPulse MongoDB
DASHBOARD_NAME=DataPulse T4 - Commerce en ligne
MONGO_HOST=mongo
MONGO_PORT=27017
MONGO_METABASE_USER=correcteur
MONGO_METABASE_PASSWORD=<annexe-confidentielle>
MONGO_AUTHDB=datapulse
SERVING_DB=datapulse
SERVING_COLLECTION=indicateurs
SERVING_FRESHNESS_FIELD=updated_at
KAFKA_TOPIC=datapulse_events
KAFKA_BOOTSTRAP=kafka:9092
PRODUCER_EVENTS_PER_SECOND=20
PRODUCER_NB_CUSTOMERS=50000
PRODUCER_NB_PRODUCTS=5000
AIRFLOW_DAG_ID=datapulse_daily
FRESHNESS_MAX_SECONDS=300
VERIFY_TIMEOUT_SECONDS=110
```

La vue live accepte `?src=/dashboard` ou `?src=/dashboard/<id>`. Le proxy local Caddy sert `dashboard/live.html`, route `/dashboard` vers Metabase et configure `frame-ancestors 'self'`, sans ouvrir d'administration. La vue live recharge elle-même chaque 60 s ; elle rejette les URLs externes, `javascript:`, `data:`, `/admin`, `/setup`, `/api` et les chemins hors `/dashboard`.

## Contrat serving `datapulse.indicateurs`

Une document par valeur d'indicateur, une ligne par catégorie pour les indicateurs par catégorie, sans aucune donnée personnelle :

```json
{
  "indicateur_id": "ca_derniere_heure",
  "nom": "CA de la derniere heure",
  "valeur": 123.45,
  "unite": "R$",
  "type": "temps_reel",
  "categorie": null,
  "periode": "last_hour",
  "window_end": "2026-12-10T00:00:00Z",
  "updated_at": "2026-12-10T00:00:00Z",
  "source": "kafka_commandes"
}
```

Champs obligatoires pour les cartes : `indicateur_id`, `valeur`, `updated_at`. Champs recommandés : `nom`, `unite`, `type`, `categorie`, `category`, `periode`, `window_end`, `source`. Les cartes scalaires trient par `updated_at` décroissant et prennent le document le plus récent par `indicateur_id`. Les cartes par catégorie lisent plusieurs documents : top 10 catégories, CA par catégorie (20 lignes), conversion par catégorie (20 lignes), commandes par heure (24 lignes). `_id`, `customer_id`, `customer_unique_id`, `customer_id_hash`, noms, emails, adresses et identifiants clients ne sont ni requis ni affichés.

**Au moins 3 indicateurs temps réel et 2 indicateurs croisés historique + flux.** Les `valeur`, `window_end`, `updated_at`, `source`, `categorie`, `origine` et références historiques détaillées restent sous la responsabilité du serving/streaming ; ce dashboard ne calcule pas lui-même les agrégats.

## Les 8 indicateurs

| N° | `indicateur_id` | Indicateur | Type | Source attendue | Résultat attendu | Actualisation |
|---:|---|---|---|---|---|---|
| 1 | `ca_derniere_heure` | Chiffre d'affaires de la dernière heure | temps réel | commandes Kafka + prix articles | `valeur` numérique en R$ | ≤ 60 s via vue live |
| 2 | `ca_derniere_heure_vs_historique` | CA dernière heure vs moyenne historique de la même heure | croisé | flux commandes + historique Olist/synth silver/gold | écart ou ratio vs moyenne historique | ≤ 60 s via vue live |
| 3 | `conversion_categorie_direct_vs_historique` | Taux de conversion en direct par catégorie comparé à l'historique Olist | croisé + temps réel | clics/paniers/commandes Kafka + historique Olist catégories | taux direct et historique ou écart par `categorie` | ≤ 60 s via vue live |
| 4 | `commandes_par_minute` | Commandes par minute | temps réel | commandes Kafka | nombre commandes / min | ≤ 60 s via vue live |
| 5 | `panier_moyen_direct` | Panier moyen en direct | temps réel | commandes + paniers Kafka | valeur moyenne panier R$ | ≤ 60 s via vue live |
| 6 | `top_categories_direct` | Top catégories en direct | temps réel | clics + commandes Kafka + produits/catégories | catégories actives et `valeur` | ≤ 60 s via vue live |
| 7 | `ca_par_categorie` | Chiffre d'affaires par catégorie | batch | Olist + synth silver/gold + produits/catégories | CA par `categorie`, `valeur` numérique | quotidien / Airflow |
| 8 | `commandes_par_heure` | Commandes par heure | batch | Olist + synth orders + dimension temps | profil commandes / heure | quotidien / Airflow |

Correspondance explicitement exigée par le PDF T4 : `ca_derniere_heure_vs_historique`, `conversion_categorie_direct_vs_historique`. Aucun identifiant client n'apparaît.

## Dernière sortie de `verify.sh`

Sortie observée **en local**, instance sans données projet ; `bronze.smoke` est un reliquat de smoke test, pas une table Olist ; `SERVICES_RUNNING=13` correspond aux services actifs, `airflow-init` et `kafka-init` étant des conteneurs one-shot terminés parmi `SERVICES_CONFIGURED=15`. Le producer et le proxy sont actifs. Cette sortie **n'est pas** une preuve production ni un run `datapulse_daily`. **Mise à jour post-run du 2026-12-11T21:32:04Z (61 s)** après le run réel `datapulse_daily` 2026-12-09 en `success` : `BRONZE_TOTAL=7173974`, `SILVER_TOTAL=5343321`, `GOLD_TOTAL=1137038`, `SERVING_LIVE_INDICATORS=7`, `SERVING_LIVE_MISSING=none`, `SERVING_LIVE_STATUS=OK`, `SERVING_BATCH_DOCUMENT_COUNT=44`, `SERVING_BATCH_STATUS=OK`, `SERVING_FRESH=true`.

Horodatage : `2026-12-10T02:47:21Z`, fin `2026-12-10T02:48:17Z`, durée observée `56 s`, limite interne `110 s` (plafonnée), exigence `< 120 s`. La sortie complète `docker compose ps`, les logs Spark et la sortie production restent à joindre en annexe C du rapport.

```text
--- 1. Services actifs - 2026-12-10T02:47:21Z ---
DataPulse verification started at 2026-12-10T02:47:21Z
SERVICES_CONFIGURED=15
SERVICES_RUNNING=13
NAME                IMAGE                             COMMAND                  SERVICE             CREATED          STATUS                 PORTS
airflow-scheduler   apache/airflow:2.10.5             "/usr/bin/dumb-init …"   airflow-scheduler   30 hours ago     Up 3 hours             8080/tcp
airflow-webserver   apache/airflow:2.10.5             "/usr/bin/dumb-init …"   airflow-webserver   30 hours ago     Up 3 hours             127.0.0.1:8081->8080/tcp
datanode            apache/hadoop:3.3.6               "/usr/local/bin/dumb…"   datanode            3 days ago       Up 3 hours
kafdrop             obsidiandynamics/kafdrop:latest   "/kafdrop.sh"            kafdrop             3 days ago       Up 3 hours             127.0.0.1:9000->9000/tcp
kafka               apache/kafka:3.8.0                "/__cacert_entrypoin…"   kafka               3 days ago       Up 3 hours             9092/tcp
metabase            metabase/metabase:latest          "/app/run_metabase.sh"   metabase            40 minutes ago   Up 40 minutes          127.0.0.1:3000->3000/tcp
mongo               mongo:7.0                         "docker-entrypoint.s…"   mongo               3 days ago       Up 3 hours             127.0.0.1:27017->27017/tcp
namenode            apache/hadoop:3.3.6               "/usr/local/bin/dumb…"   namenode            3 days ago       Up 3 hours             127.0.0.1:9870->9870/tcp
postgres            postgres:16-alpine                "docker-entrypoint.s…"   postgres            3 days ago       Up 3 hours (healthy)   5432/tcp
producer            datapulse-groupen-producer        "python /app/produce…"   producer            16 minutes ago   Up 16 minutes
proxy               caddy:2.8-alpine                  "caddy run --config …"   proxy               11 minutes ago   Up 10 minutes          127.0.0.1:8088->8088/tcp
spark-master        apache/spark:3.5.3-python3        "/opt/entrypoint.sh …"   spark-master        47 minutes ago   Up 47 minutes          127.0.0.1:8080->8080/tcp
spark-worker        apache/spark:3.5.3-python3        "/opt/entrypoint.sh …"   spark-worker        3 days ago       Up 3 hours

--- 2. Dernier message Kafka ---
KAFKA_TOPIC=datapulse_events
KAFKA_STATUS=TOPIC_EXISTS
KAFKA_LAST_MESSAGE_STATUS=OK
PARTITION=0 OFFSET=6836
CreateTime:1796870849547	Partition:0	{"event_id":"055c8bfb-6b44-4bda-a70e-6f615a109bb1","event_time":"2026-12-10T02:47:29.547+00:00","event_type":"click","session_id":"[REDACTED]","customer_id":"[REDACTED]","product_id":"prod_01922","category":"housewares","price":28.74,"quantity":null,"order_id":null,"order_value":null,"payment_type":null,"items":null,"currency":"BRL","origine":"synthetique"}
PARTITION=1 OFFSET=6718
CreateTime:1796870849847	Partition:1	{"event_id":"c64aca49-3f3a-48d9-910e-146f8b494ad8","event_time":"2026-12-10T02:47:29.847+00:00","event_type":"click","session_id":"[REDACTED]","customer_id":"[REDACTED]","product_id":"prod_00092","category":"garden_tools","price":51.98,"quantity":null,"order_id":null,"order_value":null,"payment_type":null,"items":null,"currency":"BRL","origine":"synthetique"}
PARTITION=2 OFFSET=6643
CreateTime:1796870849947	Partition:2	{"event_id":"3ede02f4-c7f2-4cb3-ab29-69e1001600b6","event_time":"2026-12-10T02:47:29.947+00:00","event_type":"click","session_id":"[REDACTED]","customer_id":"[REDACTED]","product_id":"prod_00634","category":"bed_bath_table","price":15.54,"quantity":null,"order_id":null,"order_value":null,"payment_type":null,"items":null,"currency":"BRL","origine":"synthetique"}

--- 3. Lignes par zone Iceberg (bronze / silver / gold) ---
VERIFY_ZONE_TABLE zone=bronze table=smoke rows=2
VERIFY_ZONE_TOTAL zone=bronze tables=1 rows=2
BRONZE_TOTAL=2
VERIFY_ZONE_TOTAL zone=silver tables=0 rows=0
SILVER_TOTAL=0
VERIFY_ZONE_TOTAL zone=gold tables=0 rows=0
GOLD_TOTAL=0

--- 4. Dernier run Airflow ---
AIRFLOW_DAG_ID=hello_datapulse
AIRFLOW_LAST_RUN_STATUS=OK
{"dag_id": "hello_datapulse", "end_date": "2026-12-07T01:23:57.384380+00:00", "execution_date": "2026-12-06T00:00:00+00:00", "run_id": "scheduled__2026-12-06T00:00:00+00:00", "start_date": "2026-12-07T01:23:42.593940+00:00", "state": "success"}
AIRFLOW_LAST_RUN_STATE=success

--- 5. Fraicheur de la restitution ---
SERVING_DB=datapulse
SERVING_COLLECTION=indicateurs
SERVING_FRESHNESS_FIELD=updated_at
FRESHNESS_MAX_SECONDS=300
SERVING_DOCUMENT_COUNT=0
SERVING_FRESHNESS_STATUS=EMPTY
SERVING_FRESH=false

VERIFY_DURATION_SECONDS=56
VERIFY_TIMEOUT_SECONDS=110
=== DataPulse verification terminee 2026-12-10T02:48:17Z ===
```

## Requêtes de vérification

Spark SQL :

```sql
SHOW TABLES IN lakehouse.bronze;
SHOW TABLES IN lakehouse.silver;
SHOW TABLES IN lakehouse.gold;

SELECT COUNT(*) FROM lakehouse.bronze.olist_orders;
SELECT COUNT(*) FROM lakehouse.silver.orders;
SELECT COUNT(*) FROM lakehouse.silver.quarantaine;
SELECT COUNT(*) FROM lakehouse.gold.fait_commandes;
SELECT COUNT(*) FROM lakehouse.gold.indicateurs_temps_reel;

SELECT COUNT(*) FROM lakehouse.silver.orders WHERE order_id IS NULL;
SELECT COUNT(*) FROM lakehouse.silver.orders WHERE customer_id_hash IS NULL;
SELECT COUNT(*) FROM lakehouse.gold.fait_commandes WHERE commande_id IS NULL;

SELECT order_id, COUNT(*) AS n
FROM lakehouse.silver.orders
GROUP BY order_id
HAVING COUNT(*) > 1
LIMIT 20;

SELECT commande_id, COUNT(*) AS n
FROM lakehouse.gold.fait_commandes
GROUP BY commande_id
HAVING COUNT(*) > 1
LIMIT 20;
```

Les noms gold `fait_commandes`, `commande_id`, `dim_*`, `indicateurs_temps_reel`, les colonnes obligatoires et les résultats `~N lignes` sont **à aligner avec le schéma livré par Omar** ; ils ne sont pas encore présents dans le dépôt.

Iceberg :

```sql
SELECT * FROM lakehouse.gold.fait_commandes.snapshots;
SELECT * FROM lakehouse.gold.fait_commandes.history;

SELECT COUNT(*)
FROM lakehouse.gold.fait_commandes
VERSION AS OF <snapshot_id>;

SELECT COUNT(*)
FROM lakehouse.gold.fait_commandes
TIMESTAMP AS OF <timestamp>;
```

Évolution de schéma, **à exécuter sur environnement de test**, pas sur données réelles sans validation :

```sql
ALTER TABLE lakehouse.gold.fait_commandes ADD COLUMN verification_col STRING;
DESCRIBE lakehouse.gold.fait_commandes;
```

Résultats attendus : `snapshots` ≥ 2 après rerun, `VERSION AS OF <snapshot_id>` lit un snapshot antérieur, `ALTER TABLE ADD COLUMN` n'exige pas la réécriture des données. Le silver implémente déjà `ALTER TABLE ... ADD COLUMN` sur bronze, mais la démonstration gold reste à faire.

NoSQL, lecture seule :

```javascript
use datapulse

db.indicateurs.find({ indicateur_id: "ca_derniere_heure" })
  .sort({ updated_at: -1 })
  .limit(1)

db.indicateurs.find({
  updated_at: { $gte: new Date(Date.now() - 60000) }
}).sort({ updated_at: -1 }).limit(1)

db.indicateurs.aggregate([
  { $sort: { updated_at: -1 } },
  { $limit: 1 },
  { $project: { _id: 0, indicateur_id: 1, valeur: 1, updated_at: 1 } }
])
```

Résultat attendu pour `verify.sh` : `SERVING_DOCUMENT_COUNT` > 0, `SERVING_LIVE_DOCUMENT_COUNT` > 0, `SERVING_LIVE_INDICATORS` = 7, `SERVING_LIVE_MISSING=none`, `SERVING_LIVE_STATUS=OK`, `SERVING_BATCH_DOCUMENT_COUNT` = 44, `SERVING_BATCH_STATUS=OK`, `SERVING_FRESHNESS_STATUS=OK`, `SERVING_FRESH=true`, `SERVING_AGE_SECONDS` ≥ 0 et ≤ `FRESHNESS_MAX_SECONDS` (300 par défaut), `SERVING_LATEST_AT`, `SERVING_LATEST_VALUE` numérique issu de `valeur`, donnée de moins de 5 minutes dans la vue Metabase live 60 s. `SERVING_FRESH` ne porte que sur les indicateurs temps réel : les documents batch ne peuvent plus masquer un streaming arrêté. `STALE`, `INVALID_DATE`, `FUTURE_TIMESTAMP`, `MISSING_FIELD`, `EMPTY` et `UNKNOWN` ne valent pas `SERVING_FRESH=true`.

## Où trouver chaque exigence

| Exigence PDF | Fichiers | État |
|---|---|---|
| Étape 1 ingestion batch | `ingestion/olist/download_olist.py`, `spark/batch/olist_to_bronze.py`, `spark/batch/generate_synth_history.py`, `sql/ddl/01_bronze_olist.sql` | **Partiel**, travail Omar ; DAG chaîné pendant Ablaye |
| Étape 2 Kafka | `infra/kafka/compose.yml`, `infra/ingestion`, `ingestion/producer.py`, `verify.sh`, `KAFKA_TOPIC`, `KAFKA_LAST_MESSAGE_STATUS`, `KAFKA_STATUS`, `infra/kafka/test_correcteur.sh` | **Producer + infra + verify + correcteur SASL/SCRAM read-only** ; topic `datapulse_events` créé avec 3 partitions, clé `session_id`, producer permanent 20 evt/s, PII masquée ; données Kafka persistées sur `kafka_data`, production SASL_SSL/ACL renforcé restant |
| Étape 3 lakehouse | `infra/spark/spark-defaults.conf`, `sql/ddl/01_bronze_olist.sql`, `sql/ddl/02_silver.sql`, `spark/batch/bronze_to_silver.py`, `sql/ddl`, `spark/batch` | **Bronze + silver + gold** (schéma en étoile, indicateurs, références, cartes batch) ; catalogue `lakehouse`, zones, partitionnement ; time travel (`demo_time_travel.py`) et évolution de schéma (`demo_schema_evolution.py`) démontrés ; détail `docs/data_engineering.md` |
| Étape 4 batch | `spark/batch/bronze_to_silver.py`, `spark/batch`, `sql`, `mapreduce`, `tests` | **Partiel**, silver + tests ; gold, 5 requêtes, MapReduce/Spark restants |
| Étape 5 streaming | `infra/kafka`, `spark/streaming`, `serving`, `dashboard`, `verify.sh` | **Verify streaming**, job Structured Streaming Mouhamed restant ; watermark, checkpoint, 3 indicateurs + 2 croisés |
| Étape 6 restitution | `infra/mongo/compose.yml`, `infra/mongo/init`, `serving`, `dashboard`, `infra/proxy`, `infra/metabase/provision_dashboard.py`, `infra/metabase/provision_correcteur.py`, `dashboard/datapulse_t4_metabase_dashboard.json` | **Dashboard + infra + proxy local + correcteur**, Metabase + Airflow + Mongo `correcteur` lecture seule provisionné ; modèle `indicateurs`, loader Mouhamed, clés/index, données restant |
| Étape 7 orchestration | `infra/airflow/compose.yml`, `airflow/dags/hello_datapulse.py`, `airflow/dags/datapulse_daily.py`, `spark/batch/quality_checks.py`, `serving/load_serving_batch.py`, `verify.sh`, `GRADING.md` | **Infra + verify + `datapulse_daily` + QC silver/gold + gold + publication MongoDB + retries** ; `hello_datapulse` conservé ; alertes, backfill généralisé, streaming check, run réel `datapulse_daily` restants |
| Étape 8 visualisation | `infra/metabase`, `dashboard`, `dashboard/live.html`, `dashboard/datapulse_t4_metabase_dashboard.json`, `infra/metabase/provision_dashboard.py`, `infra/metabase/provision_correcteur.py`, `infra/proxy` | **Dashboard 8 + live 60 s + proxy + `correcteur`**, données serving + production restantes |
| Étape 9 vérification | `verify.sh`, `tests`, `Makefile`, `GRADING.md`, `.github/workflows/ci.yml`, `.github/workflows/ci-cd.yml`, `.github/workflows/pr-rules.yml`, `requirements-dev.txt` | **Verify + GRADING**, **30 tests `pytest` `30 passed`** en Python 3.11 + Java 17, Shellcheck `verify.sh`, `docker compose config`, `verify.sh` réel local **56 s** avec producer et proxy ; contrôles gold/streaming + QC DAG restants ; `.github/workflows/ci-cd.yml` et `.github/workflows/pr-rules.yml` ajoutés (qualité YAML/shellcheck/compose, scan Gitleaks, tests, déploiement gaté, règles de branche PR) ; CI à valider sur GitHub |
| Qualité automatique | `tests/test_bronze_to_silver.py`, `tests/test_olist_to_bronze.py`, `tests/test_generate_synth_history.py`, `tests/test_ingestion_olist.py`, `airflow/dags`, `spark/batch/quality_checks.py` | Tests existants + `quality_controls` clés uniques/non-null, références, valeurs, quarantaine testés ; fraîcheur `_processed_at`, `_ingest_date`, `_run_date` restante ; pseudonymisation testée silver ; depuis la PR de finalisation Data Engineering : `quality_checks.py` seul (107 contrôles silver + gold, bornes et références de `quality_controls.py` reprises), fraîcheur `_ingest_date` et instantanés gold couverts |
| Déploiement | `docker-compose.yml`, `infra`, `.env.example`, `.gitignore`, `README.md`, `.github/workflows/ci-cd.yml`, `infra/proxy`, `GRADING.md`, `verify.sh` | **Reproductibilité partielle** ; producer permanent, proxy local Caddy HTTP/HTTPS + `basic_auth`, correcteur Kafka/HDFS/Mongo + read-only testés ; hébergement, domaine, HTTPS production + Let's Encrypt, Kerberos/TLS Kafka/HDFS production, Spark read-only, secrets scan, `docker stats`, rollback, J→J+30 restants |
| Rapport | `GRADING.md`, `README.md`, PDF professeur | **GRADING** ; rapport `BigData_G<n>_T4_Rapport.pdf` 25-36 pages, annexes A-E, `BigData_G<n>_Identifiants.pdf`, tableau répartition signé restants |
| Vidéo | `dashboard`, `verify.sh` | **Absente** ; vidéo 8-10 min, event source→Kafka→gold/Mongo→Metabase + verify + `verify.sh` output restante |
| Licences / données personnelles | `README.md`, `ingestion/olist/download_olist.py`, `spark/batch/generate_synth_history.py`, `spark/batch/bronze_to_silver.py`, `.gitignore` | Olist CC BY-NC-SA à confirmer ; attribution + licences rapport ; hachage salé `customer_id`, `customer_unique_id` silver ; no clear ids dashboard ; loi sénégalaise n° 2008-12 à documenter |
| Organisation | `README.md`, historique Git, `GRADING.md` | **Partiel** ; contributions Ablaye : producer/infra, proxy, correcteur, dashboard, verify, GRADING ; batch/silver Omar ; streaming/serving Mouhamed restants ; **Mouhamed n'a pas de commit visible dans cette copie** ; tableau signé + planning réel rapport |

## Contrôles avant rendu

- `./verify.sh` en moins de 2 minutes (**61 s** observées après le run complet), sortie complète horodatée recopiée ci-dessus + annexe C.
- `pytest tests/` (**71 passed**), shellcheck, `docker compose config`, scan secrets Gitleaks.
- `docker stats`, consommation totale < 11 Go en profil léger, production mesurée.
- `docker compose down` puis `docker compose up -d` : topic recréé, producer relancé, proxy actif, données non effacées.
- `git clone`, `.env`, `docker compose up -d`, chargement données documenté, producer permanent, Airflow run `{{ ds }}`, rejeu d'une date passée, dashboard check, serving freshness check, `provision_correcteur.py` idempotent.
- Aucun `.env`, mot de passe, clé, donnée personnelle ou secret dans Git.
- `verify.sh`, `GRADING.md`, `dashboard/`, `infra/metabase/provision_dashboard.py`, `infra/metabase/provision_correcteur.py`, `infra/ingestion`, `infra/proxy`, `docker-compose.yml` sans modification des parties non attribuées.
- Plateforme HTTPS accessible J→J+30 ; deux tentatives espacées de 24 h ; accès correcteur testé localement sur Metabase, Airflow, proxy, Kafka, HDFS et Mongo ; production réelle restante.
- Rapport + vidéo + identifiants confidentiels séparés + annexe E usage IA.
