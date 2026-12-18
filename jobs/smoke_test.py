from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("smoke-test")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

df = spark.range(5)
df.printSchema()
df.explain()
print("count:", df.count())
df.show()

out_path = "data/smoke"
df.write.mode("overwrite").parquet(out_path)

back = spark.read.parquet(out_path)
print("read back:", back.count())

spark.stop()