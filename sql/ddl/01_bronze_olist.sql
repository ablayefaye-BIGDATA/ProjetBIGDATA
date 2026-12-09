-- Zone bronze : données brutes chargées telles quelles (toutes les colonnes en STRING).
-- Catalogue Iceberg « lakehouse » (type hadoop, entrepôt hdfs://namenode:8020/datalake/warehouse).
-- Partitionnement par _ingest_date : chaque exécution quotidienne remplace uniquement sa partition,
-- ce qui rend l'ingestion idempotente. La colonne origine vaut « reel » (Olist) ou
-- « synthetique » (historique généré) et se propage en silver et en gold.
-- Ces tables sont aussi créées automatiquement par
-- spark/batch/olist_to_bronze.py (fonction bronze_ddl) : garder les deux synchronisés.

CREATE NAMESPACE IF NOT EXISTS lakehouse.bronze;

-- Source « olist » : jeu de données public Olist (Kaggle, CC BY-NC-SA 4.0), origine = reel.

CREATE TABLE IF NOT EXISTS lakehouse.bronze.olist_customers (
  customer_id STRING,
  customer_unique_id STRING,
  customer_zip_code_prefix STRING,
  customer_city STRING,
  customer_state STRING,
  _ingest_date DATE,
  _source_file STRING,
  _ingested_at TIMESTAMP,
  origine STRING
)
USING iceberg
PARTITIONED BY (_ingest_date)
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

CREATE TABLE IF NOT EXISTS lakehouse.bronze.olist_geolocation (
  geolocation_zip_code_prefix STRING,
  geolocation_lat STRING,
  geolocation_lng STRING,
  geolocation_city STRING,
  geolocation_state STRING,
  _ingest_date DATE,
  _source_file STRING,
  _ingested_at TIMESTAMP,
  origine STRING
)
USING iceberg
PARTITIONED BY (_ingest_date)
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

CREATE TABLE IF NOT EXISTS lakehouse.bronze.olist_order_items (
  order_id STRING,
  order_item_id STRING,
  product_id STRING,
  seller_id STRING,
  shipping_limit_date STRING,
  price STRING,
  freight_value STRING,
  _ingest_date DATE,
  _source_file STRING,
  _ingested_at TIMESTAMP,
  origine STRING
)
USING iceberg
PARTITIONED BY (_ingest_date)
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

CREATE TABLE IF NOT EXISTS lakehouse.bronze.olist_order_payments (
  order_id STRING,
  payment_sequential STRING,
  payment_type STRING,
  payment_installments STRING,
  payment_value STRING,
  _ingest_date DATE,
  _source_file STRING,
  _ingested_at TIMESTAMP,
  origine STRING
)
USING iceberg
PARTITIONED BY (_ingest_date)
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

CREATE TABLE IF NOT EXISTS lakehouse.bronze.olist_order_reviews (
  review_id STRING,
  order_id STRING,
  review_score STRING,
  review_comment_title STRING,
  review_comment_message STRING,
  review_creation_date STRING,
  review_answer_timestamp STRING,
  _ingest_date DATE,
  _source_file STRING,
  _ingested_at TIMESTAMP,
  origine STRING
)
USING iceberg
PARTITIONED BY (_ingest_date)
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

CREATE TABLE IF NOT EXISTS lakehouse.bronze.olist_orders (
  order_id STRING,
  customer_id STRING,
  order_status STRING,
  order_purchase_timestamp STRING,
  order_approved_at STRING,
  order_delivered_carrier_date STRING,
  order_delivered_customer_date STRING,
  order_estimated_delivery_date STRING,
  _ingest_date DATE,
  _source_file STRING,
  _ingested_at TIMESTAMP,
  origine STRING
)
USING iceberg
PARTITIONED BY (_ingest_date)
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

CREATE TABLE IF NOT EXISTS lakehouse.bronze.olist_products (
  product_id STRING,
  product_category_name STRING,
  product_name_lenght STRING,
  product_description_lenght STRING,
  product_photos_qty STRING,
  product_weight_g STRING,
  product_length_cm STRING,
  product_height_cm STRING,
  product_width_cm STRING,
  _ingest_date DATE,
  _source_file STRING,
  _ingested_at TIMESTAMP,
  origine STRING
)
USING iceberg
PARTITIONED BY (_ingest_date)
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

CREATE TABLE IF NOT EXISTS lakehouse.bronze.olist_sellers (
  seller_id STRING,
  seller_zip_code_prefix STRING,
  seller_city STRING,
  seller_state STRING,
  _ingest_date DATE,
  _source_file STRING,
  _ingested_at TIMESTAMP,
  origine STRING
)
USING iceberg
PARTITIONED BY (_ingest_date)
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

CREATE TABLE IF NOT EXISTS lakehouse.bronze.product_category_translation (
  product_category_name STRING,
  product_category_name_english STRING,
  _ingest_date DATE,
  _source_file STRING,
  _ingested_at TIMESTAMP,
  origine STRING
)
USING iceberg
PARTITIONED BY (_ingest_date)
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

-- Source « synth » : historique synthétique calé sur Olist (spark/batch/generate_synth_history.py), origine = synthetique.

CREATE TABLE IF NOT EXISTS lakehouse.bronze.synth_orders (
  order_id STRING,
  customer_id STRING,
  order_status STRING,
  order_purchase_timestamp STRING,
  order_approved_at STRING,
  order_delivered_carrier_date STRING,
  order_delivered_customer_date STRING,
  order_estimated_delivery_date STRING,
  _ingest_date DATE,
  _source_file STRING,
  _ingested_at TIMESTAMP,
  origine STRING
)
USING iceberg
PARTITIONED BY (_ingest_date)
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

CREATE TABLE IF NOT EXISTS lakehouse.bronze.synth_order_items (
  order_id STRING,
  order_item_id STRING,
  product_id STRING,
  seller_id STRING,
  shipping_limit_date STRING,
  price STRING,
  freight_value STRING,
  _ingest_date DATE,
  _source_file STRING,
  _ingested_at TIMESTAMP,
  origine STRING
)
USING iceberg
PARTITIONED BY (_ingest_date)
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

CREATE TABLE IF NOT EXISTS lakehouse.bronze.synth_order_payments (
  order_id STRING,
  payment_sequential STRING,
  payment_type STRING,
  payment_installments STRING,
  payment_value STRING,
  _ingest_date DATE,
  _source_file STRING,
  _ingested_at TIMESTAMP,
  origine STRING
)
USING iceberg
PARTITIONED BY (_ingest_date)
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

CREATE TABLE IF NOT EXISTS lakehouse.bronze.synth_order_reviews (
  review_id STRING,
  order_id STRING,
  review_score STRING,
  review_comment_title STRING,
  review_comment_message STRING,
  review_creation_date STRING,
  review_answer_timestamp STRING,
  _ingest_date DATE,
  _source_file STRING,
  _ingested_at TIMESTAMP,
  origine STRING
)
USING iceberg
PARTITIONED BY (_ingest_date)
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

CREATE TABLE IF NOT EXISTS lakehouse.bronze.synth_customers (
  customer_id STRING,
  customer_unique_id STRING,
  customer_zip_code_prefix STRING,
  customer_city STRING,
  customer_state STRING,
  _ingest_date DATE,
  _source_file STRING,
  _ingested_at TIMESTAMP,
  origine STRING
)
USING iceberg
PARTITIONED BY (_ingest_date)
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet');

-- Tables créées avant l'ajout de la colonne origine : évolution de schéma Iceberg, sans réécriture
-- des fichiers de données (faite automatiquement par olist_to_bronze.py, fonction evolve_schema).
-- ALTER TABLE lakehouse.bronze.olist_orders ADD COLUMN origine STRING;
