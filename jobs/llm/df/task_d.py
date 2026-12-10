from pyspark.sql import SparkSession, functions as F
import sys


def main():
    inp, out = sys.argv[1], sys.argv[2]
    spark = SparkSession.builder.appName("task_d_top_routes").getOrCreate()

    raw = spark.read.text(inp).select(F.col("value").alias("line"))

    parts = raw.select(F.split(F.col("line"), ",", -1).alias("p"))
    parts = parts.filter(F.size("p") == 19)

    int_re = r"^[+-]?\d+$"
    df = parts.select(
        F.trim(F.col("p").getItem(7)).alias("pu_s"),
        F.trim(F.col("p").getItem(8)).alias("do_s"),
    ).filter(F.col("pu_s").rlike(int_re) & F.col("do_s").rlike(int_re))

    df = df.select(
        F.col("pu_s").cast("int").alias("PULocationID"),
        F.col("do_s").cast("int").alias("DOLocationID"),
    ).filter(F.col("PULocationID").isNotNull() & F.col("DOLocationID").isNotNull())

    top = (
        df.groupBy("PULocationID", "DOLocationID")
        .agg(F.count(F.lit(1)).alias("trips"))
        .orderBy(F.col("trips").desc(), F.col("PULocationID").asc(), F.col("DOLocationID").asc())
        .limit(10)
    )

    (
        top.coalesce(1)
        .write.mode("errorifexists")
        .option("header", "false")
        .csv(out)
    )

    spark.stop()


if __name__ == "__main__":
    main()