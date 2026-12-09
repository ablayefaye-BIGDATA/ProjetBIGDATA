-- Zone silver : données nettoyées, typées et pseudonymisées (sources réelle et synthétique réunies).
-- Construite par spark/batch/bronze_to_silver.py (fonction silver_ddl) : garder les deux synchronisés.
-- Chaque table porte origine (« reel » / « synthetique »), _ingest_date (partition bronze lue) et
-- _processed_at. Les tables sont entièrement remplacées à chaque exécution (nouvel instantané Iceberg).
-- Partitionnement caché : orders par mois d'achat et order_reviews par mois de création, colonnes
-- les plus filtrées par période ; les autres tables (référentiels, < 1 Go) ne sont pas partitionnées.
-- Les identifiants clients n'existent ici que sous forme de SHA-256 salé (customer_id_hash).

CREATE NAMESPACE IF NOT EXISTS lakehouse.silver;

CREATE TABLE IF NOT EXISTS lakehouse.silver.customers (
  customer_id_hash STRING,
  customer_unique_id_hash STRING,
  zip_code_prefix STRING,
  city STRING,
  state STRING,
  origine STRING,
  _ingest_date DATE,
  _processed_at TIMESTAMP
)
USING iceberg
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

CREATE TABLE IF NOT EXISTS lakehouse.silver.sellers (
  seller_id STRING,
  zip_code_prefix STRING,
  city STRING,
  state STRING,
  origine STRING,
  _ingest_date DATE,
  _processed_at TIMESTAMP
)
USING iceberg
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

CREATE TABLE IF NOT EXISTS lakehouse.silver.products (
  product_id STRING,
  category STRING,
  category_pt STRING,
  name_length INT,
  description_length INT,
  photos_qty INT,
  weight_g INT,
  length_cm INT,
  height_cm INT,
  width_cm INT,
  origine STRING,
  _ingest_date DATE,
  _processed_at TIMESTAMP
)
USING iceberg
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

CREATE TABLE IF NOT EXISTS lakehouse.silver.geolocation (
  zip_code_prefix STRING,
  lat DOUBLE,
  lng DOUBLE,
  city STRING,
  state STRING,
  origine STRING,
  _ingest_date DATE,
  _processed_at TIMESTAMP
)
USING iceberg
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

CREATE TABLE IF NOT EXISTS lakehouse.silver.orders (
  order_id STRING,
  customer_id_hash STRING,
  order_status STRING,
  purchase_ts TIMESTAMP,
  approved_ts TIMESTAMP,
  delivered_carrier_ts TIMESTAMP,
  delivered_customer_ts TIMESTAMP,
  estimated_delivery_date DATE,
  origine STRING,
  _ingest_date DATE,
  _processed_at TIMESTAMP
)
USING iceberg
PARTITIONED BY (months(purchase_ts))
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

CREATE TABLE IF NOT EXISTS lakehouse.silver.order_items (
  order_id STRING,
  order_item_id INT,
  product_id STRING,
  seller_id STRING,
  shipping_limit_ts TIMESTAMP,
  price DECIMAL(12,2),
  freight_value DECIMAL(12,2),
  origine STRING,
  _ingest_date DATE,
  _processed_at TIMESTAMP
)
USING iceberg
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

CREATE TABLE IF NOT EXISTS lakehouse.silver.order_payments (
  order_id STRING,
  payment_sequential INT,
  payment_type STRING,
  payment_installments INT,
  payment_value DECIMAL(12,2),
  origine STRING,
  _ingest_date DATE,
  _processed_at TIMESTAMP
)
USING iceberg
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

CREATE TABLE IF NOT EXISTS lakehouse.silver.order_reviews (
  review_id STRING,
  order_id STRING,
  review_score INT,
  review_comment_title STRING,
  review_comment_message STRING,
  review_creation_ts TIMESTAMP,
  review_answer_ts TIMESTAMP,
  origine STRING,
  _ingest_date DATE,
  _processed_at TIMESTAMP
)
USING iceberg
PARTITIONED BY (months(review_creation_ts))
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

-- Lignes rejetées : table source, motif, clé et copie JSON de la ligne bronze (pseudonymisée).
-- Remplacée pour chaque date d'exécution (_run_date).
CREATE TABLE IF NOT EXISTS lakehouse.silver.quarantaine (
  source_table STRING,
  origine STRING,
  motif STRING,
  cle STRING,
  ligne STRING,
  _ingest_date DATE,
  _run_date DATE,
  _rejected_at TIMESTAMP
)
USING iceberg
PARTITIONED BY (_run_date)
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');
