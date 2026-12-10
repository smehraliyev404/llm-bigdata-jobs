from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main(input_path, output_path):
    spark = (
        SparkSession.builder.appName("task_a_long_trips_df")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .config("spark.sql.ansi.enabled", "false")
        .getOrCreate()
    )

    raw = spark.read.text(input_path)

    # limit=-1 keeps trailing empty fields, so the field count is exact
    parts = raw.select(F.split(F.col("value"), ",", -1).alias("f"))
    parts = parts.filter(F.size("f") == 19)

    ts_col = F.col("f").getItem(1)
    pu = F.col("f").getItem(7)
    do = F.col("f").getItem(8)
    dist = F.col("f").getItem(4)
    total = F.col("f").getItem(16)

    int_re = r"^[+-]?\d+$"
    num_re = r"^[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?$"
    ts_re = r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$"

    valid = (
        ts_col.rlike(ts_re)
        & F.to_timestamp(ts_col, "yyyy-MM-dd HH:mm:ss").isNotNull()
        & pu.rlike(int_re) & pu.cast("int").isNotNull()
        & do.rlike(int_re) & do.cast("int").isNotNull()
        & dist.rlike(num_re) & dist.cast("double").isNotNull()
        & total.rlike(num_re) & total.cast("double").isNotNull()
    )

    result = (
        parts.filter(valid)
        .filter(dist.cast("double") > 20)
        .select(F.concat_ws(",", ts_col, pu, do, dist, total).alias("value"))
    )

    result.write.mode("errorifexists").text(output_path)
    spark.stop()


if __name__ == "__main__":
    import sys

    if len(sys.argv) != 3:
        sys.stderr.write("usage: task_a.py <input> <output>\n")
        sys.exit(1)
    main(sys.argv[1], sys.argv[2])