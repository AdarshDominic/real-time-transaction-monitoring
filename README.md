# Real-Time Transaction Monitoring Demo (Kafka + Postgres + Python)

This is a runnable demo of a **real-time transaction monitoring system**:
- Generates transactions in real time (producer)
- Streams them through Kafka (Redpanda)
- Applies simple monitoring rules (velocity + amount anomaly + loop)
- Writes alerts + transactions to Postgres
- Shows a live Streamlit dashboard

## Prereqs
- Docker + Docker Compose
- Python 3.10+

## 1) Start Kafka + Postgres
```bash
docker compose up -d
```
This starts:
- Redpanda (Kafka-compatible) on `localhost:9092`
- Postgres on `localhost:5432` (db: `rtm`, user/pass: `rtm/rtm`)

## 2) Create a virtualenv + install deps
```bash
python -m venv .venv
source .venv/bin/activate   # (Windows: .venv\Scripts\activate)
pip install -r requirements.txt
```

## 3) Initialize database tables
```bash
python scripts/init_db.py
```

## 4) Run the monitor (consumer + rules)
```bash
python services/monitor_service.py
```

## 5) Run the producer (generates transactions)
In another terminal:
```bash
python services/txn_producer.py
```

## 6) Run the dashboard
In another terminal:
```bash
streamlit run dashboard/app.py
```

Open Streamlit in the browser. You should see transactions and alerts updating live.

---

## Rules included
- **Velocity**: > `N` txns in last `window_seconds` per customer
- **High amount**: amount > `high_amount_threshold`
- **Loop (simple)**: repeated back-and-forth between two parties within `loop_window_seconds`

Tweak thresholds in `services/config.py`.

## Notes
This is a demo for learning/portfolio. In production you would add:
- Schema Registry (Avro/Protobuf), stronger idempotency, auth, encryption
- Case management workflow, alert throttling, audit S3 lake
- Spark/Flink for large scale stateful features
