from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main():
    import sys
    if len(sys.argv) != 3:
        print("usage: task_b.py <input> <output>", file=sys.stderr)
        sys.exit(1)
    in_path, out_path = sys.argv[1], sys.argv[2]

    spark = SparkSession.builder.appName("task_b_df").getOrCreate()
    spark.conf.set("spark.sql.ansi.enabled", "false")
    spark.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")

    lines = spark.read.text(in_path)

    # limit=-1 keeps trailing empty fields, so the field count is exact
    parts = F.split(F.col("value"), ",", -1)
    df = lines.select(parts.alias("f")).where(F.size("f") == 19)

    parsed = df.select(
        F.to_timestamp(F.col("f").getItem(1), "yyyy-MM-dd HH:mm:ss").alias("pickup"),
        F.col("f").getItem(10).cast("double").alias("fare"),
        F.col("f").getItem(13).cast("double").alias("tip"),
    )

    def finite(c):
        return c.isNotNull() & ~F.isnan(c) & (F.abs(c) != F.lit(float("inf")))

    valid = parsed.where(F.col("pickup").isNotNull() & finite(F.col("fare")) & finite(F.col("tip")))

    agg = (
        valid.groupBy(F.hour("pickup").alias("hour"))
        .agg(
            F.count(F.lit(1)).alias("trips"),
            F.avg("fare").alias("avg_fare"),
            F.avg("tip").alias("avg_tip"),
        )
        .orderBy("hour")
    )

    def fmt(c):
        # round half up to 2 decimals; "+ 0.0" turns -0.0 into 0.0
        return F.format_string("%.2f", F.round(c, 2) + F.lit(0.0))

    result = agg.select(
        F.concat_ws(
            ",",
            F.col("hour").cast("string"),
            F.col("trips").cast("string"),
            fmt(F.col("avg_fare")),
            fmt(F.col("avg_tip")),
        ).alias("line")
    )

    result.coalesce(1).write.mode("errorifexists").text(out_path)
    spark.stop()


if __name__ == "__main__":
    main()