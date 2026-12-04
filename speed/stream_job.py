"""ShopPulse - Spark Structured Streaming job (speed path).

One job, two outputs, both written to Redis:

1) 1-minute KPIs
     kpi:min:<epoch>      hash: minute, revenue_usd, orders, views, carts (24 h TTL)
     kpi:minutes          sorted set of all minutes (score = epoch seconds, UTC)
     kpi:latest_minute    epoch of the newest minute seen

2) "Trending now" = top 10 products of the last 10 minutes (event time)
     trending:now         sorted set, member = "id | brand | category", score = interest score
     trending:w:<epoch>   helper: scores of ALL products of one 10-minute window (2 h TTL)
     product:<id>         hash with brand / category of a product (24 h TTL)

   Interest score = views x 1 + carts x 3 + purchases x 5

Runs inside the spark-stream container:
    docker compose run --rm spark-stream
"""
import os

import redis
from alerts import check_alerts, load_baseline
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, LongType, StringType, StructField,
                               StructType)

KAFKA_BOOTSTRAP = "kafka:19092"      # inside Docker (localhost:9092 is for the laptop)
TOPIC = "events"
REDIS_HOST = "redis"
REDIS_PORT = 6379
KEY_TTL_SECONDS = 24 * 3600
WINDOW_TTL_SECONDS = 2 * 3600
TS_RETENTION_MS = 24 * 3600 * 1000   # keep the Grafana time series for 24 h
TREND_MINUTES = 10                   # length of the trending window
TOP_N = 10
# "earliest" = also read what is already in the topic; use "latest" for a live demo
STARTING_OFFSETS = os.environ.get("STARTING_OFFSETS", "earliest")
# Hourly baseline for the alerts (MOCK for now; replace with Andreea's table)
BASELINE_FILE = os.environ.get("BASELINE_FILE", "/opt/shoppulse/speed/baseline_mock.csv")
ALERT_SIGMA = float(os.environ.get("ALERT_SIGMA", "3"))
BASELINE = load_baseline(BASELINE_FILE)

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
         .appName("ShopPulse-stream")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")


def get_redis():
    return redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)


# ---------------------------------------------------------------- source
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
                                     "yyyy-MM-dd HH:mm:ss"))
          # wait up to 2 minutes for late events, then close the window
          .withWatermark("event_ts", "2 minutes"))

# ---------------------------------------------------------------- 1) KPIs
kpis = (events
        .groupBy(F.window("event_ts", "1 minute"))
        .agg(
            F.sum(F.when(F.col("event_type") == "purchase", F.col("price"))
                  .otherwise(0.0)).alias("revenue_usd"),
            F.count(F.when(F.col("event_type") == "purchase", 1)).alias("orders"),
            F.count(F.when(F.col("event_type") == "view", 1)).alias("views"),
            F.count(F.when(F.col("event_type") == "cart", 1)).alias("carts"),
            # real clock time at which the first event of this minute was replayed
            F.min(F.col("replay_time").cast("timestamp")).alias("wall"))
        .select(F.col("window.start").cast("long").alias("minute_ts"),
                F.date_format("window.start", "yyyy-MM-dd HH:mm").alias("minute"),
                "revenue_usd", "orders", "views", "carts",
                (F.col("wall").cast("double") * 1000).cast("long").alias("wall_ms")))


def write_kpis(batch_df, batch_id):
    """Each row = CURRENT totals of one 1-minute window -> just overwrite."""
    rows = batch_df.collect()
    if not rows:
        return
    r = get_redis()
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

    # Time series for Grafana (RedisTimeSeries). The timestamp is the real clock
    # time of the replay, so the dashboard moves live ("last 15 minutes").
    # Separate pipeline: if the module is missing, the KPIs above are still saved.
    ts_pipe = r.pipeline(transaction=False)
    for row in rows:
        if row["wall_ms"] is None:
            continue
        wall = int(row["wall_ms"])
        for name, value in (("revenue", round(float(row["revenue_usd"] or 0.0), 2)),
                            ("orders", int(row["orders"])),
                            ("views", int(row["views"])),
                            ("carts", int(row["carts"]))):
            ts_pipe.execute_command("TS.ADD", f"ts:{name}", wall, value,
                                    "RETENTION", TS_RETENTION_MS,
                                    "ON_DUPLICATE", "LAST")
    try:
        ts_pipe.execute()
    except redis.ResponseError as e:
        print(f"[warning] RedisTimeSeries write failed: {e}", flush=True)

    current = r.get("kpi:latest_minute")
    newest = latest if current is None else max(latest, int(current))
    r.set("kpi:latest_minute", newest)

    # Alerts: evaluate the minutes that are now complete
    for alert in check_alerts(r, newest, BASELINE, ALERT_SIGMA):
        print(f"[ALERT] {alert}", flush=True)

    print(f"[kpi batch {batch_id}] {len(rows)} minute window(s) -> Redis", flush=True)


# ---------------------------------------------------------------- 2) trending
# 10-minute windows that slide every minute, one score per (window, product).
trending = (events
            .groupBy(F.window("event_ts", f"{TREND_MINUTES} minutes", "1 minute"),
                     "product_id")
            .agg(
                F.sum(F.when(F.col("event_type") == "view", 1)
                      .when(F.col("event_type") == "cart", 3)
                      .when(F.col("event_type") == "purchase", 5)
                      .otherwise(0)).alias("score"),
                F.max("brand").alias("brand"),             # max() ignores nulls
                F.max("category_code").alias("category"))
            .select(F.col("window.start").cast("long").alias("w_start"),
                    "product_id", "score", "brand", "category"))


def write_trending(batch_df, batch_id):
    """update mode only emits the products that CHANGED in this batch, so the
    full picture is kept in Redis (one sorted set per window) and the top 10 is
    read from there."""
    rows = batch_df.collect()
    if not rows:
        return
    r = get_redis()
    pipe = r.pipeline()
    latest = 0
    info = {}                                   # product_id -> {brand, category}
    for row in rows:
        ws = int(row["w_start"])
        pid = row["product_id"]
        wkey = f"trending:w:{ws}"
        pipe.zadd(wkey, {str(pid): int(row["score"])})
        pipe.expire(wkey, WINDOW_TTL_SECONDS)
        if row["brand"]:
            info.setdefault(pid, {})["brand"] = row["brand"]
        if row["category"]:
            info.setdefault(pid, {})["category"] = row["category"]
        latest = max(latest, ws)
    for pid, fields in info.items():
        pipe.hset(f"product:{pid}", mapping=fields)
        pipe.expire(f"product:{pid}", KEY_TTL_SECONDS)
    pipe.execute()

    # A batch with older (late) events must not move "now" backwards:
    # keep the newest window start seen across all batches.
    prev = r.get("trending:latest_ws")
    if prev is not None:
        latest = max(latest, int(prev))
    r.set("trending:latest_ws", latest)

    # The window that covers the LAST 10 minutes of data starts 9 minutes
    # before the newest window start.
    target = latest - (TREND_MINUTES - 1) * 60
    top = r.zrevrange(f"trending:w:{target}", 0, TOP_N - 1, withscores=True)

    pipe = r.pipeline()
    pipe.delete("trending:now")
    for pid, score in top:
        p = r.hgetall(f"product:{pid}")
        member = f"{pid} | {p.get('brand', 'unknown')} | {p.get('category', 'unknown')}"
        pipe.zadd("trending:now", {member: score})
    pipe.set("trending:window_start", target)
    pipe.execute()
    print(f"[trending batch {batch_id}] top {len(top)} products -> Redis "
          f"(window start {target})", flush=True)


# ---------------------------------------------------------------- start
q_kpis = (kpis.writeStream
          .outputMode("update")
          .foreachBatch(write_kpis)
          .option("checkpointLocation", "/tmp/checkpoints/kpis")
          .trigger(processingTime="10 seconds")
          .start())

q_trending = (trending.writeStream
              .outputMode("update")
              .foreachBatch(write_trending)
              .option("checkpointLocation", "/tmp/checkpoints/trending")
              .trigger(processingTime="10 seconds")
              .start())

try:
    spark.streams.awaitAnyTermination()
except KeyboardInterrupt:
    print("Stopping streams...")
    for q in spark.streams.active:
        q.stop()
