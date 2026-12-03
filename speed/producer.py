"""ShopPulse - replay producer (speed path).

Reads the November 2019 events in chronological order and sends each one
as a JSON message to the Kafka topic "events". The original event_time is
kept; a replay_time field (the real send time) is added.

NOTE: the data is REPLAYED, not live. The store does not offer a live feed.

Examples (run from the project root, with the venv active):
  python speed/producer.py --limit 20 --speed 0            # quick test
  python speed/producer.py --speed 60                      # 1 min of data / second
  python speed/producer.py --start "2019-11-29 00:00:00"   # jump to Black Friday
"""
import argparse
import json
import time
from datetime import datetime, timezone

import pandas as pd
from confluent_kafka import Producer


def parse_args():
    p = argparse.ArgumentParser(description="ShopPulse replay producer")
    p.add_argument("--file", default="data/2019-Nov.csv", help="path to the November CSV")
    p.add_argument("--topic", default="events", help="Kafka topic")
    p.add_argument("--bootstrap", default="localhost:9092", help="Kafka address")
    p.add_argument("--speed", type=float, default=60.0,
                   help="seconds of data per real second (0 = as fast as possible)")
    p.add_argument("--start", default="2019-11-01 00:00:00",
                   help='replay start, format "YYYY-MM-DD HH:MM:SS"')
    p.add_argument("--limit", type=int, default=0, help="stop after N events (0 = no limit)")
    p.add_argument("--chunk", type=int, default=100_000, help="rows read from CSV at a time")
    return p.parse_args()


def send(producer, topic, rec):
    """Send one event; wait a little if the local buffer is full."""
    payload = json.dumps(rec, default=str).encode("utf-8")
    key = str(rec.get("user_session")).encode("utf-8")
    while True:
        try:
            producer.produce(topic, value=payload, key=key)
            break
        except BufferError:
            producer.poll(0.5)
    producer.poll(0)


def main():
    args = parse_args()
    producer = Producer({"bootstrap.servers": args.bootstrap, "linger.ms": 20})

    sent = 0
    started = False       # True once we reached the --start date
    first_sec = None      # event time (seconds) of the first replayed event
    t0 = None             # real clock when the first event was sent
    epoch = pd.Timestamp("1970-01-01")
    t_report = time.monotonic()

    print(f"Replaying {args.file} -> topic '{args.topic}' on {args.bootstrap}")
    print(f"start={args.start}  speed={args.speed}  limit={args.limit or 'none'}")

    try:
        for n_chunk, chunk in enumerate(pd.read_csv(args.file, chunksize=args.chunk)):
            if not started:
                # event_time looks like "2019-11-01 00:00:00 UTC": first 19 chars sort correctly
                chunk = chunk[chunk["event_time"].str[:19] >= args.start]
                if chunk.empty:
                    if n_chunk % 50 == 0:
                        print(f"  skipping to start date... ({(n_chunk + 1) * args.chunk:,} rows read)")
                    continue
                started = True

            ts = pd.to_datetime(chunk["event_time"].str[:19])
            secs = (ts - epoch).dt.total_seconds().to_numpy()
            # NaN (missing brand/category) -> None -> null in JSON
            records = chunk.astype(object).where(chunk.notna(), None).to_dict("records")

            for rec, sec in zip(records, secs):
                if first_sec is None:
                    first_sec = sec
                    t0 = time.monotonic()

                if args.speed > 0:
                    wait = (sec - first_sec) / args.speed - (time.monotonic() - t0)
                    if wait > 0.002:
                        time.sleep(wait)

                rec["replay_time"] = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
                send(producer, args.topic, rec)
                sent += 1

                if sent % 10_000 == 0:
                    now = time.monotonic()
                    rate = 10_000 / (now - t_report)
                    t_report = now
                    print(f"  sent {sent:>10,}  data time {rec['event_time']}  ~{rate:,.0f} events/s")

                if args.limit and sent >= args.limit:
                    raise StopIteration
    except StopIteration:
        pass
    except KeyboardInterrupt:
        print("\nStopped by user.")
    finally:
        producer.flush(10)
        print(f"Done. {sent:,} events sent.")


if __name__ == "__main__":
    main()
