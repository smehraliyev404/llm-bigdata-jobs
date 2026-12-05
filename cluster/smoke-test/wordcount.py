# Tiny PySpark job to check that Spark runs on YARN (not part of the project tasks)
import sys
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("smoke-test-wordcount").getOrCreate()
lines = spark.sparkContext.textFile(sys.argv[1])
counts = (lines.flatMap(lambda l: l.split())
               .map(lambda w: (w.lower(), 1))
               .reduceByKey(lambda a, b: a + b))
for word, n in counts.takeOrdered(5, key=lambda x: -x[1]):
    print(word, n)
print("Executors ran on YARN, master =", spark.sparkContext.master)
spark.stop()
