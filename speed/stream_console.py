"""ShopPulse - Spark Structured Streaming, step 1: read Kafka and print.

Reads the topic "events", parses the JSON into columns and prints
every micro-batch to the console. No KPIs yet - this step only proves
that Spark can talk to Kafka and understands our schema.

Runs inside the spark-stream container (see docker-compose.yml):
    docker compose run --rm spark-stream
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, regexp_replace, to_timestamp
from pyspark.sql.types import (DoubleType, LongType, StringType, StructField,
                               StructType)

# Inside Docker the broker is kafka:19092 (localhost:9092 is for your laptop)
KAFKA_BOOTSTRAP = "kafka:19092"
TOPIC = "events"

# Same columns as the CSV + replay_time added by the producer
SCHEMA = StructType([
    StructField("event_time", StringType()),
    StructField("event_type", StringType()),
    StructField("product_id", LongType()),
    StructField("category_id", LongType()),
    StructField("category_code", StringType()),
    StructField("brand", StringType()),
    StructField("price", DoubleType()),
    StructField("user_id", LongType()),
    StructField("user_session", StringType()),
    StructField("replay_time", StringType()),
])

spark = (SparkSession.builder
         .appName("ShopPulse-console")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

raw = (spark.readStream
       .format("kafka")
       .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
       .option("subscribe", TOPIC)
       .option("startingOffsets", "earliest")   # read what is already in the topic
       .option("maxOffsetsPerTrigger", 1000)    # at most 1000 events per micro-batch
       .load())

events = (raw
          .select(from_json(col("value").cast("string"), SCHEMA).alias("e"))
          .select("e.*")
          # "2019-11-01 00:00:02 UTC" -> real timestamp (event time, used for windows later)
          .withColumn("event_ts",
                      to_timestamp(regexp_replace("event_time", " UTC$", ""),
                                   "yyyy-MM-dd HH:mm:ss")))

query = (events
         .select("event_ts", "event_type", "product_id", "brand", "price", "user_session")
         .writeStream
         .format("console")
         .outputMode("append")
         .option("truncate", "false")
         .option("numRows", 10)
         .trigger(processingTime="5 seconds")
         .start())

query.awaitTermination()
