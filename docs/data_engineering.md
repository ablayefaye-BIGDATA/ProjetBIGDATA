# Data Engineering : lakehouse, traitements batch et qualité des données

Ce document décrit la partie batch de DataPulse : comment les données Olist passent de fichiers
CSV bruts à un schéma en étoile et aux cartes du tableau de bord, quels contrôles garantissent
leur qualité, et pourquoi ces choix ont été faits. Les chiffres viennent d'exécutions complètes
sur le profil léger (1 cœur Spark, 1 Go par exécuteur).

Commandes, durées et contrat des tâches Airflow : [`spark/batch/README.md`](../spark/batch/README.md).

## 1. Vue d'ensemble

```text
Kaggle (Olist, 9 CSV)                       generate_synth_history.py (8 copies décalées)
        │ download_olist.py (WebHDFS)                      │
        ▼                                                   ▼
HDFS /datalake/bronze/olist/date=…           HDFS /datalake/bronze/synth/date=…
        └──────────────┬────────────────────────────────────┘
                       ▼ olist_to_bronze.py
  BRONZE  lakehouse.bronze.olist_* (9) + synth_* (5)   5 585 506 lignes, texte brut
                       ▼ bronze_to_silver.py
  SILVER  lakehouse.silver.* (8) + quarantaine          5 305 722 lignes, typées, pseudonymisées
                       ▼ quality_checks.py --layer silver   (porte bloquante)
                       ▼ silver_to_gold.py
  GOLD    schéma en étoile + ind_* + ref_* + serving     1 136 271 lignes, sans donnée personnelle
                       ▼ quality_checks.py --layer gold
                       ▼ serving/load_serving_batch.py
  MongoDB datapulse.indicateurs  ──►  Metabase (cartes ca_par_categorie, commandes_par_heure)
```

Toutes les tables sont au format **Apache Iceberg 1.6.1** (format v2, Parquet), dans le catalogue
`lakehouse` (type hadoop, entrepôt `hdfs://namenode:8020/datalake/warehouse`), traitées par
**Spark 3.5.3**. Les DDL versionnés sont dans [`sql/ddl/`](../sql/ddl/) ; un test vérifie qu'ils
correspondent exactement aux tables créées par les jobs.

### Conventions de nommage

| Élément | Convention | Exemples |
|---|---|---|
| Namespace | une zone = un namespace | `bronze`, `silver`, `gold`, `audit`, `demo` |
| Bronze | `<source>_<entité Olist>` | `olist_orders`, `synth_orders` |
| Silver | nom d'entité Olist en anglais | `orders`, `order_items`, `quarantaine` |
| Gold | `dim_*`, `fait_*`, `ind_*` (indicateurs), `ref_*` (références du streaming), `serving_*` (restitution) | `fait_ventes`, `ref_indice_horaire` |
| Colonnes techniques | préfixe `_` | `_ingest_date`, `_run_date`, `_processed_at` |
| Traçabilité réel / synthétique | colonne `origine` dans toutes les zones | `reel`, `synthetique` |

## 2. Bronze : copie fidèle des sources

| Choix | Raison |
|---|---|
| Toutes les colonnes en `STRING` | une valeur illisible n'interrompt pas le chargement ; le typage et le rejet se font en silver, où ils sont tracés |
| Colonnes `_ingest_date`, `_source_file`, `_ingested_at`, `origine` | savoir d'où vient chaque ligne et quand elle est arrivée |
| Partition `_ingest_date`, écriture `overwritePartitions` | relancer une date remplace son chargement sans doublon |
| Fichiers CSV conservés intacts dans HDFS, manifeste SHA-256 | rejouer toute la chaîne sans retélécharger ; le téléchargement ne refait rien si le manifeste est identique |

L'historique synthétique (4 034 584 lignes) copie 8 fois chaque commande Olist valide, décalée de
k années en semaines entières (heure et jour de semaine identiques), prix à ±10 %. Il est
déterministe (graine 42) et sert au volume exigé par le sujet ; il n'entre jamais dans les
références du streaming.

## 3. Silver : données nettoyées, typées et pseudonymisées

`bronze_to_silver.py` lit la dernière partition bronze des deux sources, réunies, et applique à
chaque entité :

1. **Typage** : dates en `TIMESTAMP`, montants en `DECIMAL(12,2)`, entiers en `INT`.
2. **Normalisation** : villes en minuscules sans accents, États en majuscules, préfixes de code
   postal sur 5 chiffres, faute `lenght` des colonnes produits corrigée.
3. **Valeurs manquantes** : catégorie absente → `unknown`, catégorie sans traduction → nom
   portugais ; les autres colonnes facultatives restent `NULL`.
4. **Pseudonymisation** : `customer_id` et `customer_unique_id` → SHA-256 salé
   (`PSEUDONYMIZATION_SALT`, lu dans l'environnement, jamais dans le dépôt).
5. **Règles de rejet** : la première règle violée donne le motif, la ligne part en quarantaine.
6. **Dédoublonnage** : doublons exacts supprimés ; deux lignes différentes de même clé → une
   gardée, l'autre en quarantaine (« doublon de clé »).

| Table silver | Clé | Lignes | Règles de rejet (motifs) | Partition |
|---|---|---:|---|---|
| `customers` | `customer_id_hash` | 877 705 | identifiant manquant, État inconnu | – |
| `sellers` | `seller_id` | 3 095 | identifiant manquant, État inconnu | – |
| `products` | `product_id` | 32 951 | identifiant manquant, mesure invalide | – |
| `geolocation` | – | 720 463 | code postal manquant, coordonnées hors du Brésil, État inconnu | – |
| `orders` | `order_id` | 877 705 | identifiant manquant, date d'achat invalide, statut inconnu, livraison avant l'achat, client inconnu | `months(purchase_ts)` |
| `order_items` | `order_id`, `order_item_id` | 1 001 018 | numéro < 1, prix ≤ 0, port < 0, commande / produit / vendeur inconnu | – |
| `order_payments` | `order_id`, `payment_sequential` | 916 857 | numéro < 1, type inconnu, échéances ou montant invalide, commande inconnue | – |
| `order_reviews` | `review_id`, `order_id` | 875 928 | note hors 1-5, date invalide, commande inconnue | `months(review_creation_ts)` |
| `quarantaine` | – | 55 | copie de la ligne rejetée + table, origine, motif | `_run_date` |

Les rejets ne sont pas supprimés mais **mis en quarantaine** : on garde la preuve de chaque rejet
et on peut corriger une règle trop stricte. La table géolocalisation perd 279 700 doublons exacts.

## 4. Gold : schéma en étoile et indicateurs

### 4.1 Modèle

```text
                 dim_temps (temps_key = aaaammjjhh)
                        │
dim_produit ──── fait_ventes (1 ligne = 1 article vendu) ──── dim_vendeur
 (produit_key)          │                                      (vendeur_key)
                 dim_geographie (etat_key = UF du client)
```

| Table | Grain / clé | Lignes | Contenu |
|---|---|---:|---|
| `fait_ventes` | article de commande (`order_id`, `order_item_id`) | 1 001 018 | prix, port, montant, statut, `est_vendue`, délai, retard, note, paiement, `origine` ; partition `months(purchase_ts)` |
| `dim_temps` | heure (`temps_key`) | 87 562 | date, année, trimestre, mois, jour de semaine, week-end, heure |
| `dim_produit` | `produit_key` | 32 951 | catégorie (anglais, portugais), poids, dimensions, photos |
| `dim_geographie` | `etat_key` | 27 | nom de l'État, grande région IBGE |
| `dim_vendeur` | `vendeur_key` | 3 095 | État et région du vendeur |

Choix de modélisation :

- **Grain article** : c'est le niveau le plus fin où produit et vendeur sont connus ; les mesures
  propres à la commande (délai, note, paiement) y sont répétées et ramenées à une ligne par
  commande avant d'être moyennées (cf. requêtes SQL).
- **Temps à l'heure** : les indicateurs croisés du streaming comparent le direct au profil
  historique par jour et par heure.
- **Vente** = commande ni `canceled` ni `unavailable` (`est_vendue`), même définition partout.
- **Aucune donnée personnelle** : ni identifiant client, ni ville, ni code postal ; seul l'État
  du client figure dans les faits.

### 4.2 Tables dérivées

| Table | Lignes | Usage |
|---|---:|---|
| `ind_ca_mensuel_categorie` | 7 812 | indicateur 6 : CA, commandes, articles par mois et catégorie |
| `ind_top_categories_etat` | 270 | indicateur 7 : 10 premières catégories de chaque État |
| `ind_panier_moyen` | 119 | indicateur 8 : panier moyen mensuel |
| `ind_delai_livraison` | 3 131 | indicateur 9 : délai moyen et médian, taux de retard par mois et État |
| `ref_indice_horaire` | 168 | référence de l'indicateur croisé 4 (réel uniquement) |
| `ref_part_categorie` | 74 | référence de l'indicateur croisé 5 (réel uniquement) |
| `serving_indicateurs_batch` | 44 | cartes `ca_par_categorie` (20) et `commandes_par_heure` (24), au format MongoDB |

Les références ne prennent que le réel : le streaming compare l'activité en direct à un
comportement observé, pas à des copies générées.

### 4.3 Restitution vers le tableau de bord

`serving_indicateurs_batch` a exactement les champs des documents `datapulse.indicateurs`
(`indicateur_id`, `nom`, `valeur`, `unite`, `type`, `categorie`, `periode`, `rang`,
`window_end`, `updated_at`, `source`, `origine`). [`serving/load_serving_batch.py`](../serving/load_serving_batch.py) les copie dans MongoDB
avec un `_id` stable par emplacement (`ca_par_categorie|01` … `commandes_par_heure|24`) et un
remplacement (upsert) : une relance réécrit les mêmes 44 documents, sans toucher ceux du
streaming. Il refuse de publier une restitution incomplète. `updated_at` est une chaîne ISO UTC,
comme dans le streaming, pour que le tri de fraîcheur de `verify.sh` reste valable.

## 5. Fonctionnalités Iceberg

| Fonctionnalité | Où | Démonstration |
|---|---|---|
| **Time travel** | chaque exécution crée un instantané ; l'ancien reste lisible | `demo_time_travel.py` : mise à jour erronée du panier moyen 2018 (160,49 → 16 049 R$), relecture par `VERSION AS OF` et `TIMESTAMP AS OF`, retour par `CALL lakehouse.system.rollback_to_snapshot` |
| **Évolution de schéma** | `olist_to_bronze.py` (`evolve_schema`) a ajouté `origine` aux tables bronze déjà chargées | `demo_schema_evolution.py` : `ADD COLUMN`, élargissement `INT → BIGINT`, `RENAME COLUMN`, sans réécrire aucun fichier de données ; les anciennes lignes lisent `NULL`, l'ancien schéma est relu par `VERSION AS OF` |
| **Partitionnement caché** | `months(purchase_ts)` sur `fait_ventes` et `silver.orders` | une requête filtrée sur une période ne lit que les mois concernés, sans colonne de partition à connaître |
| **Écritures atomiques et idempotentes** | `overwrite`, `overwritePartitions`, `DELETE` + `append` | relancer un job pour la même date donne le même résultat |

## 6. Contrôles qualité

**Une seule implémentation** : [`spark/batch/quality_checks.py`](../spark/batch/quality_checks.py),
lancée deux fois par le DAG. `--layer silver` est une porte bloquante avant le gold ;
`--layer gold` contrôle le résultat avant de publier dans MongoDB. Chaque résultat est enregistré
dans `lakehouse.audit.controles_qualite` (contrôle, table, valeur mesurée, seuil, statut), et le
job sort en code 1 dès qu'un contrôle échoue (`QUALITY_STATUS=FAILED`).

| Contrôle | Ce qui est vérifié | Silver | Gold | Seuil |
|---|---|---:|---:|---|
| volume | chaque table contrôlée a au moins une ligne | 7 | 9 | ≥ 1 ligne |
| unicite | aucune clé métier en double | 7 | 9 | 0 doublon |
| non_nul | colonnes obligatoires (identifiants, dates, montants, `origine`…) | 24 | 21 | 0 nul |
| bornes | prix et montants > 0, port et paiements ≥ 0, notes 1-5, numéros ≥ 1, parts 0-1 | 7 | 6 | 0 valeur hors bornes |
| integrite | clés étrangères : commande → client, article → commande / produit / vendeur, paiement et avis → commande ; faits → 4 dimensions | 6 | 4 | 0 orpheline |
| fraicheur | silver contient les données réelles du jour ; tables gold réécrites depuis moins de 24 h | 1 | 5 | 0 jour, ≤ 24 h |
| quarantaine | part des lignes rejetées le jour même | 1 | – | ≤ 10 % dans le DAG (1 % par défaut) |
| **Total** | | **53** | **54** | **107** |

Les contrôles de bornes en silver redoublent volontairement les règles de rejet de
`bronze_to_silver.py` : ils détectent une régression du job lui-même (règle supprimée ou cassée).
La requête 8 de [`sql/analyses/requetes_gold.sql`](../sql/analyses/requetes_gold.sql) recalcule
les 2 cartes du tableau de bord depuis la table de faits et compte les écarts (0 attendu).

## 7. Orchestration (DAG `datapulse_daily`)

```text
download_olist → bronze_olist → synth_history → bronze_synth → silver
  → quality_controls (silver) → gold → quality_gold → serving_batch
```

Quotidien, `catchup=False`, une exécution à la fois, 2 reprises à 5 minutes d'intervalle. Les
tâches Spark passent par `docker exec spark-master spark-submit …` (socket Docker monté dans
`airflow-scheduler` uniquement). Chaque tâche est idempotente : une reprise ne crée pas de
doublon. Une tâche en échec bloque les suivantes : un silver invalide n'atteint jamais le gold,
et un gold invalide n'est jamais publié dans le tableau de bord.

## 8. Requêtes analytiques

[`sql/analyses/requetes_gold.sql`](../sql/analyses/requetes_gold.sql), exécutées par
`run_sql.py` : croissance annuelle (`LAG`), Pareto des catégories, logistique par État, effet du
retard sur la note, top 3 des vendeurs par région (`RANK`), paiements par tranche de montant,
représentativité du synthétique, et cohérence des cartes du tableau de bord. Les analyses de
comportement portent sur le réel ; les cartes du tableau de bord couvrent tout l'historique.

## 9. Tests

Les tests pytest (`tests/`) couvrent chaque transformation sur de petites données construites à
la main : règles silver et quarantaine, pseudonymisation, faits et dimensions, indicateurs,
références (réel uniquement), format des documents MongoDB, requêtes SQL, contrôles qualité
(chacun doit échouer sur une donnée fautive), scripts MapReduce. La CI GitHub Actions les exécute
à chaque pull request.
