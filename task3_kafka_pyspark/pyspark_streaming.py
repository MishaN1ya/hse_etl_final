from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType,
                               IntegerType, ArrayType)

KAFKA_BOOTSTRAP = "rc1a-8g77k910q2ngh6d7.mdb.yandexcloud.net:9091"
TOPIC           = "applications"
KAFKA_USER      = "producer_user"
KAFKA_PASSWORD  = "1234567qQ!"
BUCKET          = "etl-module-misha"
OUTPUT_PATH     = f"s3a://{BUCKET}/kafka_output/applications_flat"
CHECKPOINT_PATH = f"s3a://{BUCKET}/kafka_output/_checkpoint"

schema = StructType([
    StructField("application_id", StringType()),
    StructField("customer", StructType([
        StructField("customer_id", StringType()),
        StructField("region", StringType()),
    ])),
    StructField("loan", StructType([
        StructField("amount", IntegerType()),
        StructField("term_months", IntegerType()),
    ])),
    StructField("scoring", StructType([
        StructField("score", IntegerType()),
        StructField("risk_level", StringType()),
    ])),
    StructField("documents", ArrayType(StructType([
        StructField("type", StringType()),
        StructField("status", StringType()),
    ]))),
    StructField("decision_status", StringType()),
    StructField("submitted_at", StringType()),
])


def main():
    spark = (SparkSession.builder
             .appName("kafka-applications-flatten")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    raw = (spark.readStream
           .format("kafka")
           .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
           .option("subscribe", TOPIC)
           .option("startingOffsets", "earliest")
           .option("kafka.security.protocol", "SASL_SSL")
           .option("kafka.sasl.mechanism", "SCRAM-SHA-512")
           .option("kafka.sasl.jaas.config",
                   "org.apache.kafka.common.security.scram.ScramLoginModule "
                   f'required username="{KAFKA_USER}" password="{KAFKA_PASSWORD}";')
           .load())

    parsed = (raw.selectExpr("CAST(value AS STRING) AS json_str")
                 .select(F.from_json("json_str", schema).alias("d"))
                 .select(
                     F.col("d.application_id").alias("application_id"),
                     F.col("d.customer.customer_id").alias("customer_id"),
                     F.col("d.customer.region").alias("region"),
                     F.col("d.loan.amount").alias("loan_amount"),
                     F.col("d.loan.term_months").alias("term_months"),
                     F.col("d.scoring.score").alias("score"),
                     F.col("d.scoring.risk_level").alias("risk_level"),
                     F.col("d.documents")[0]["type"].alias("doc_type"),
                     F.col("d.documents")[0]["status"].alias("doc_status"),
                     F.col("d.decision_status").alias("decision_status"),
                     F.to_timestamp("d.submitted_at").alias("submitted_at"),
                 ))

    query = (parsed.writeStream
             .format("parquet")
             .option("path", OUTPUT_PATH)
             .option("checkpointLocation", CHECKPOINT_PATH)
             .outputMode("append")
             .trigger(processingTime="30 seconds")
             .start())

    query.awaitTermination()


if __name__ == "__main__":
    main()
