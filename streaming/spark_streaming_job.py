from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

spark = (
    SparkSession.builder
    .appName("TransactionStreaming")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


schema = StructType([
    StructField("user_id", StringType(), True),
    StructField("amount", IntegerType(), True),
    StructField("timestamp", StringType(), True),
    StructField("source", StringType(), True)
])


raw_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "tx-kafka:29092")
    .option("subscribe", "transactions")
    .option("startingOffsets", "latest")
    .load()
)

parsed_df = (
    raw_df
    .selectExpr("CAST(value AS STRING)")
    .select(from_json(col("value"), schema).alias("data"))
    .select("data.*")
)


df = parsed_df.withColumn(
    "event_time",
    to_timestamp("timestamp")
)

df_validated = (
    df
    .withColumn(
        "error_reason",
        when(col("user_id").isNull(), "user_id is null")
        .when(col("amount").isNull(), "amount is null")
        .when(col("event_time").isNull(), "invalid timestamp")
        .when(col("amount") < 1, "amount out of range")
        .when(col("amount") > 10_000_000, "amount out of range")
        .when(~col("source").isin("mobile", "web", "pos"), "invalid source")
        .otherwise(None)
    )
    .withColumn("is_valid", col("error_reason").isNull())
)


dedup_df = (
    df_validated
    .withWatermark("event_time", "3 minutes")
    .dropDuplicates(["user_id", "event_time"])
)


final_df = dedup_df.withColumn(
    "is_valid",
    when(col("event_time") < current_timestamp() - expr("INTERVAL 3 MINUTES"), False)
    .otherwise(col("is_valid"))
).withColumn(
    "error_reason",
    when(col("event_time") < current_timestamp() - expr("INTERVAL 3 MINUTES"), "late event")
    .otherwise(col("error_reason"))
)


valid_df = final_df.filter(col("is_valid") == True)
invalid_df = final_df.filter(col("is_valid") == False)


valid_df.selectExpr(
    "to_json(struct(*)) AS value"
).writeStream \
.format("kafka") \
.option("kafka.bootstrap.servers", "tx-kafka:29092") \
.option("topic", "transactions_valid") \
.option("checkpointLocation", "/tmp/checkpoints/valid") \
.start()

invalid_df.selectExpr(
    "to_json(struct(*)) AS value"
).writeStream \
.format("kafka") \
.option("kafka.bootstrap.servers", "tx-kafka:29092") \
.option("topic", "transactions_dlq") \
.option("checkpointLocation", "/tmp/checkpoints/dlq") \
.start()


window_df = (
    valid_df
    .groupBy(window(col("event_time"), "1 minute"))
    .agg(sum("amount").alias("running_total"))
)

console_query = (
    window_df
    .withColumn("timestamp", current_timestamp())
    .select("timestamp", "running_total")
    .writeStream
    .outputMode("complete")
    .format("console")
    .option("truncate", False)
    .start()
)

spark.streams.awaitAnyTermination()
