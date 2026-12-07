from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("smoke-test").getOrCreate()
print("COUNT =", spark.range(1000).count())

path = "hdfs://namenode:8020/datalake/bronze/_smoke"
spark.range(10).write.mode("overwrite").parquet(path)
print("HDFS OK, lignes relues =", spark.read.parquet(path).count())
spark.stop()