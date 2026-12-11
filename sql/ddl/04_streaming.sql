-- Voie temps réel : tables Iceberg alimentées par spark/streaming/streaming_indicateurs.py
-- (le job exécute ce fichier au démarrage ; tout est en IF NOT EXISTS, donc relançable).

CREATE NAMESPACE IF NOT EXISTS lakehouse.bronze;
CREATE NAMESPACE IF NOT EXISTS lakehouse.silver;
CREATE NAMESPACE IF NOT EXISTS lakehouse.gold;

-- Bronze : le flux Kafka brut, sans aucune transformation (archive).
CREATE TABLE IF NOT EXISTS lakehouse.bronze.flux_evenements (
  kafka_key STRING,
  value STRING,
  topic STRING,
  kafka_partition INT,
  kafka_offset BIGINT,
  kafka_timestamp TIMESTAMP,
  _ingested_at TIMESTAMP
)
USING iceberg
PARTITIONED BY (days(kafka_timestamp))
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

-- Silver : événements nettoyés, dédoublonnés, identifiants clients pseudonymisés (sel + SHA-256).
CREATE TABLE IF NOT EXISTS lakehouse.silver.evenements_temps_reel (
  event_id STRING,
  event_ts TIMESTAMP,
  event_type STRING,
  session_id STRING,
  customer_hash STRING,
  product_id STRING,
  category STRING,
  price DOUBLE,
  quantity INT,
  order_id STRING,
  order_value DOUBLE,
  payment_type STRING,
  items ARRAY<STRUCT<product_id: STRING, category: STRING, price: DOUBLE, quantity: INT>>,
  currency STRING,
  origine STRING,
  _processed_at TIMESTAMP
)
USING iceberg
PARTITIONED BY (days(event_ts))
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

-- Gold : agrégats par fenêtre d'une minute et par catégorie (catégorie '__TOUS__' = ligne de
-- totaux : commandes et chiffre d'affaires de la boutique entière). Mise à jour par MERGE.
CREATE TABLE IF NOT EXISTS lakehouse.gold.indicateurs_temps_reel (
  window_start TIMESTAMP,
  window_end TIMESTAMP,
  categorie STRING,
  nb_clics BIGINT,
  nb_paniers BIGINT,
  nb_commandes BIGINT,
  ca_commandes DOUBLE,
  nb_articles BIGINT,
  ca_articles DOUBLE,
  origine STRING,
  _processed_at TIMESTAMP
)
USING iceberg
PARTITIONED BY (days(window_start))
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');
