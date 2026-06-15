import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main():
    bucket = "etl-module-misha"
    src = sys.argv[1] if len(sys.argv) > 1 else f"s3a://{bucket}/input/applications.csv"
    dst = sys.argv[2] if len(sys.argv) > 2 else f"s3a://{bucket}/output/applications_agg"

    spark = (SparkSession.builder
             .appName("applications-aggregation")
             .getOrCreate())

    df = (spark.read
          .option("header", "true")
          .option("inferSchema", "true")
          .csv(src))

    df = df.withColumn("event_time", F.to_timestamp("event_time")) \
           .withColumn("event_date", F.to_date("event_time"))

    agg = (df.groupBy("event_date", "region_code", "product_type", "decision_status")
             .agg(
                 F.count("*").alias("applications_cnt"),
                 F.round(F.avg("credit_score"), 1).alias("avg_credit_score"),
                 F.sum("requested_amount").alias("sum_requested"),
                 F.sum("approved_amount").alias("sum_approved"),
                 F.round(F.avg("processing_time_sec"), 1).alias("avg_processing_sec"))
             .orderBy("event_date", "region_code"))

    agg.show(20, truncate=False)

    (agg.coalesce(1)
        .write.mode("overwrite")
        .option("header", "true")
        .parquet(dst))

    (agg.coalesce(1)
        .write.mode("overwrite")
        .option("header", "true")
        .csv(dst + "_csv"))

    spark.stop()


if __name__ == "__main__":
    main()
