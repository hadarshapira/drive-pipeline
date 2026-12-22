"""
Smoke test for the local Spark environment (the AWS Glue 5 Docker image).

Checks that Spark starts, runs a job and can write and read Parquet on the
mounted project folder. Run it once after `docker compose pull`:

    docker compose run --rm glue spark-submit jobs/smoke_test.py

Expected output ends with "count: 5" and "read back: 5".
"""

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("smoke-test")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

df = spark.range(5)             # one column "id", values 0..4
df.printSchema()
df.explain()                    # the physical plan Spark will run
print("count:", df.count())
df.show()

out_path = "data/smoke"         # under the bind-mounted project folder (gitignored)
df.write.mode("overwrite").parquet(out_path)

back = spark.read.parquet(out_path)
print("read back:", back.count())

spark.stop()
