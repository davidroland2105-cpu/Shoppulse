"""ShopPulse - Spark Structured Streaming, step 2: 1-minute KPIs -> Redis.

Reads the topic "events", groups the events into 1-minute windows (by the
EVENT time, not the arrival time) and computes per window:
    revenue_usd  - sum of prices of 'purchase' events
    orders       - number of 'purchase' events
    views        - number of 'view' events
    carts        - number of 'cart' events

Results are written to Redis:
    kpi:min:<epoch>     hash with the 4 KPIs of that minute  (expires after 24 h)
    kpi:minutes         sorted set of all minutes (score = epoch seconds, UTC)
    kpi:latest_minute   epoch of the newest minute seen

Runs inside the spark-stream container:
    docker compose run --rm spark-stream
"""
import os

import redis
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, LongType, StringType, StructField,
                               StructType)

KAFKA_BOOTSTRAP = "kafka:19092"      # inside Docker (localhost:9092 is for the laptop)
TOPIC = "events"
REDIS_HOST = "redis"
REDIS_PORT = 6379
KEY_TTL_SECONDS = 24 * 3600
# "earliest" = also read what is already in the topic; use "latest" for a live demo
STARTING_OFFSETS = os.environ.get("STARTING_OFFSETS", "earliest")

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
         .appName("ShopPulse-kpis")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

raw = (spark.readStream
       .format("kafka")
       .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
       .option("subscribe", TOPIC)
       .option("startingOffsets", STARTING_OFFSETS)
       .option("maxOffsetsPerTrigger", 100000)
       .load())

events = (raw
          .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e"))
          .select("e.*")
          .withColumn("event_ts",
                      F.to_timestamp(F.regexp_replace("event_time", " UTC$", ""),
                                     "yyyy-MM-dd HH:mm:ss")))

# Watermark: wait up to 2 minutes for late events, then close the window.
kpis = (events
        .withWatermark("event_ts", "2 minutes")
        .groupBy(F.window("event_ts", "1 minute"))
        .agg(
            F.sum(F.when(F.col("event_type") == "purchase", F.col("price"))
                  .otherwise(0.0)).alias("revenue_usd"),
            F.count(F.when(F.col("event_type") == "purchase", 1)).alias("orders"),
            F.count(F.when(F.col("event_type") == "view", 1)).alias("views"),
            F.count(F.when(F.col("event_type") == "cart", 1)).alias("carts"))
        .select(F.col("window.start").cast("long").alias("minute_ts"),
                F.date_format("window.start", "yyyy-MM-dd HH:mm").alias("minute"),
                "revenue_usd", "orders", "views", "carts"))


def write_to_redis(batch_df, batch_id):
    """Called once per micro-batch with the windows that changed in it.
    Each row holds the CURRENT totals of its window, so we simply overwrite."""
    rows = batch_df.collect()          # only a few windows per batch -> small
    if not rows:
        return

    r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
    pipe = r.pipeline()
    latest = 0
    for row in rows:
        ts = int(row["minute_ts"])
        key = f"kpi:min:{ts}"
        pipe.hset(key, mapping={
            "minute": row["minute"],
            "revenue_usd": round(float(row["revenue_usd"] or 0.0), 2),
            "orders": int(row["orders"]),
            "views": int(row["views"]),
            "carts": int(row["carts"]),
        })
        pipe.expire(key, KEY_TTL_SECONDS)
        pipe.zadd("kpi:minutes", {str(ts): ts})
        latest = max(latest, ts)
    pipe.execute()

    current = r.get("kpi:latest_minute")
    if current is None or latest > int(current):
        r.set("kpi:latest_minute", latest)

    print(f"[batch {batch_id}] wrote {len(rows)} minute window(s) to Redis, "
          f"newest window epoch = {latest}", flush=True)


query = (kpis.writeStream
         .outputMode("update")                       # re-emit windows whose totals changed
         .foreachBatch(write_to_redis)
         .option("checkpointLocation", "/tmp/checkpoints/kpis")
         .trigger(processingTime="5 seconds")
         .start())

try:
    query.awaitTermination()
except KeyboardInterrupt:
    print("Stopping stream...")
    query.stop()
