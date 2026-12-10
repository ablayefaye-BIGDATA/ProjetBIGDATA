-- Zone gold : schéma en étoile et tables d'indicateurs prêtes pour Metabase.
-- Construite par spark/batch/silver_to_gold.py (fonction gold_ddl) : garder les deux synchronisés.
-- Aucune donnée personnelle : ni identifiant client (même pseudonymisé), ni code postal, ni ville.
-- Chaque exécution remplace toutes les tables (nouvel instantané Iceberg, time travel possible).

CREATE NAMESPACE IF NOT EXISTS lakehouse.gold;

-- Schéma en étoile : dimensions (le grain géographique s'arrête à l'État, cf. fiche de cadrage).
CREATE TABLE IF NOT EXISTS lakehouse.gold.dim_temps (
  temps_key INT,
  date DATE,
  annee INT,
  trimestre INT,
  mois INT,
  nom_mois STRING,
  annee_mois STRING,
  jour INT,
  jour_semaine INT,
  nom_jour STRING,
  est_weekend BOOLEAN,
  heure INT,
  _processed_at TIMESTAMP
)
USING iceberg
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

CREATE TABLE IF NOT EXISTS lakehouse.gold.dim_geographie (
  etat_key STRING,
  nom_etat STRING,
  region STRING,
  _processed_at TIMESTAMP
)
USING iceberg
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

CREATE TABLE IF NOT EXISTS lakehouse.gold.dim_produit (
  produit_key STRING,
  categorie STRING,
  categorie_pt STRING,
  poids_g INT,
  longueur_cm INT,
  hauteur_cm INT,
  largeur_cm INT,
  nb_photos INT,
  _processed_at TIMESTAMP
)
USING iceberg
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

CREATE TABLE IF NOT EXISTS lakehouse.gold.dim_vendeur (
  vendeur_key STRING,
  etat_vendeur STRING,
  region_vendeur STRING,
  _processed_at TIMESTAMP
)
USING iceberg
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

-- Table de faits : une ligne par article commandé, partitionnement caché par mois d'achat.
-- est_vendue = commande ni annulée ni indisponible ; origine = 'reel' ou 'synthetique'.
CREATE TABLE IF NOT EXISTS lakehouse.gold.fait_ventes (
  order_id STRING,
  order_item_id INT,
  temps_key INT,
  purchase_ts TIMESTAMP,
  produit_key STRING,
  vendeur_key STRING,
  etat_client STRING,
  statut_commande STRING,
  est_vendue BOOLEAN,
  prix DECIMAL(12,2),
  frais_port DECIMAL(12,2),
  montant DECIMAL(12,2),
  nb_articles_commande INT,
  delai_livraison_jours DOUBLE,
  en_retard BOOLEAN,
  note_avis DOUBLE,
  type_paiement STRING,
  nb_echeances INT,
  origine STRING,
  _processed_at TIMESTAMP
)
USING iceberg
PARTITIONED BY (months(purchase_ts))
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

-- Indicateurs batch n° 6 à 9 (historique complet, ventes uniquement).
CREATE TABLE IF NOT EXISTS lakehouse.gold.ind_ca_mensuel_categorie (
  annee_mois STRING,
  categorie STRING,
  ca DECIMAL(18,2),
  nb_commandes BIGINT,
  nb_articles BIGINT,
  _processed_at TIMESTAMP
)
USING iceberg
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

CREATE TABLE IF NOT EXISTS lakehouse.gold.ind_top_categories_etat (
  etat STRING,
  nom_etat STRING,
  rang INT,
  categorie STRING,
  ca DECIMAL(18,2),
  nb_commandes BIGINT,
  _processed_at TIMESTAMP
)
USING iceberg
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

CREATE TABLE IF NOT EXISTS lakehouse.gold.ind_panier_moyen (
  annee_mois STRING,
  nb_commandes BIGINT,
  ca DECIMAL(18,2),
  panier_moyen DECIMAL(12,2),
  _processed_at TIMESTAMP
)
USING iceberg
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

CREATE TABLE IF NOT EXISTS lakehouse.gold.ind_delai_livraison (
  annee_mois STRING,
  etat STRING,
  nb_commandes_livrees BIGINT,
  delai_moyen_jours DOUBLE,
  delai_median_jours DOUBLE,
  taux_retard DOUBLE,
  _processed_at TIMESTAMP
)
USING iceberg
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

-- Références des indicateurs croisés n° 4 et 5 : calculées sur origine = 'reel' uniquement,
-- lues par le job de streaming pour comparer le flux temps réel à l'historique.
CREATE TABLE IF NOT EXISTS lakehouse.gold.ref_indice_horaire (
  jour_semaine INT,
  nom_jour STRING,
  heure INT,
  ca DECIMAL(18,2),
  nb_commandes BIGINT,
  indice_jour_heure DOUBLE,
  indice_heure DOUBLE,
  _processed_at TIMESTAMP
)
USING iceberg
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

CREATE TABLE IF NOT EXISTS lakehouse.gold.ref_part_categorie (
  categorie STRING,
  nb_commandes BIGINT,
  nb_articles BIGINT,
  ca DECIMAL(18,2),
  part_commandes DOUBLE,
  part_ca DOUBLE,
  _processed_at TIMESTAMP
)
USING iceberg
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

-- Restitution des 2 cartes batch du tableau de bord (ca_par_categorie : 20 lignes,
-- commandes_par_heure : 24 lignes), au format des documents MongoDB datapulse.indicateurs.
CREATE TABLE IF NOT EXISTS lakehouse.gold.serving_indicateurs_batch (
  indicateur_id STRING,
  nom STRING,
  valeur DOUBLE,
  unite STRING,
  type STRING,
  categorie STRING,
  category STRING,
  periode STRING,
  rang INT,
  window_end STRING,
  updated_at STRING,
  source STRING,
  origine STRING,
  _processed_at TIMESTAMP
)
USING iceberg
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');
