from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("iceberg-smoke").getOrCreate()
for zone in ("bronze", "silver", "gold"):
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lakehouse.{zone}")
spark.sql("SHOW NAMESPACES IN lakehouse").show()

spark.sql("CREATE TABLE IF NOT EXISTS lakehouse.bronze.smoke (id BIGINT, label STRING) USING iceberg")
spark.sql("INSERT INTO lakehouse.bronze.smoke VALUES (1, 'a'), (2, 'b')")
spark.sql("SELECT * FROM lakehouse.bronze.smoke").show()
spark.sql("SELECT snapshot_id, committed_at FROM lakehouse.bronze.smoke.snapshots").show(truncate=False)
spark.stop()