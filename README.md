# ShopPulse

Big Data project: a replayed e-commerce event stream (Kaggle REES46, Nov 2019) turned into a near-real-time dashboard.
The **speed path** is implemented. The **batch path** (MinIO, PostgreSQL, Spark batch) is planned.

## Architecture

CSV replay → Python producer → Kafka → Spark Structured Streaming → Redis Stack → Grafana

Spark computes, every 10 seconds:
- 1-minute KPIs: revenue, orders, views, carts
- top 10 trending products over a sliding 10-minute window
- purchase alerts: a minute is flagged when purchases deviate 3 standard deviations from an hourly baseline (mock baseline for now: `speed/baseline_mock.csv`)

## Run

```powershell
docker compose up -d
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic events --partitions 3 --bootstrap-server localhost:9092
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic fx-rates --partitions 1 --bootstrap-server localhost:9092
docker compose run --rm spark-stream          # terminal 1
python -u speed/producer.py --speed 30        # terminal 2 (venv active)
```

Grafana: http://localhost:3000 (admin / admin), dashboard **ShopPulse**.

Producer options: `--speed` (data seconds per real second, 0 = max), `--start "2019-11-29 00:00:00"`, `--limit N`, `--outage-start/--outage-end` (simulated checkout outage).

## Stop

`docker compose stop` keeps topics and dashboards. `docker compose down -v` wipes everything.

## Limitations

- The stream is a replay of historical data, not a live feed.
- The alert baseline is a mock until the batch path provides the real table.
- The Grafana dashboard is not yet exported into the repository.

## Team

Andreea Rac: batch path. David Roland: speed path (producer, Kafka, Spark Streaming, Redis, alerts, Grafana).
