import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

INT_RE = r"^[+-]?\d+$"
NUM_RE = r"^[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?$"


def main():
    if len(sys.argv) != 4:
        sys.stderr.write("usage: task_c.py <input> <output> <lookup>\n")
        sys.exit(1)

    in_path, out_path, lookup_path = sys.argv[1], sys.argv[2], sys.argv[3]

    spark = SparkSession.builder.appName("task_c_borough_revenue").getOrCreate()

    # ---- Trips: read raw lines, split with limit -1 to keep trailing empty fields
    raw = spark.read.text(in_path)
    parts = F.split(F.col("value"), ",", -1)

    trips = (
        raw.select(parts.alias("p"))
        .where(F.size("p") == 19)
        .select(
            F.trim(F.col("p").getItem(7)).alias("pu_s"),
            F.trim(F.col("p").getItem(16)).alias("amt_s"),
        )
        .where(F.col("pu_s").rlike(INT_RE) & F.col("amt_s").rlike(NUM_RE))
        .select(
            F.col("pu_s").cast("int").alias("PULocationID"),
            F.col("amt_s").cast("decimal(28,10)").alias("total_amount"),
        )
        .where(F.col("PULocationID").isNotNull() & F.col("total_amount").isNotNull())
    )

    # ---- Zone lookup
    lookup_schema = StructType([
        StructField("LocationID", IntegerType(), True),
        StructField("Borough", StringType(), True),
        StructField("Zone", StringType(), True),
        StructField("service_zone", StringType(), True),
    ])
    lookup = (
        spark.read.schema(lookup_schema)
        .option("header", "false")
        .csv(lookup_path)
        .where(F.col("LocationID").isNotNull())
        .select("LocationID", "Borough")
    )

    # ---- Join + aggregate
    joined = trips.join(
        F.broadcast(lookup),
        trips["PULocationID"] == lookup["LocationID"],
        "inner",
    )

    agg = (
        joined.groupBy("Borough")
        .agg(
            F.count(F.lit(1)).alias("trips"),
            F.sum("total_amount").alias("revenue_raw"),
        )
        .select(
            "Borough",
            "trips",
            F.round(F.col("revenue_raw"), 2).cast("decimal(38,2)").alias("revenue"),
        )
        .orderBy(F.col("revenue").desc(), F.col("Borough").asc())
    )

    result = agg.select(
        F.col("Borough"),
        F.col("trips").cast("string").alias("trips"),
        F.col("revenue").cast("string").alias("revenue"),
    ).coalesce(1)

    result.write.mode("errorifexists").option("header", "false").csv(out_path)

    spark.stop()


if __name__ == "__main__":
    main()