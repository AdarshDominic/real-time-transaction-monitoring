import json
import uuid
from datetime import datetime, timezone, timedelta
from collections import defaultdict, deque

import psycopg
from confluent_kafka import Consumer, Producer

from services.config import (
    KAFKA_BOOTSTRAP, KAFKA_TOPIC_TXN, KAFKA_TOPIC_ALERTS,
    PG_HOST, PG_PORT, PG_DB, PG_USER, PG_PASSWORD,
    VELOCITY_WINDOW_SECONDS, VELOCITY_MAX_TXNS,
    HIGH_AMOUNT_THRESHOLD,
    LOOP_WINDOW_SECONDS, LOOP_MIN_BACK_AND_FORTH
)

# ----------------------------
# In-memory state (demo rules)
# ----------------------------
velocity_state = defaultdict(lambda: deque())   # customer_id -> deque[timestamps]
edge_state = defaultdict(lambda: deque())       # (a,b) -> deque[timestamps]


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def pg_conninfo() -> str:
    return f"host={PG_HOST} port={PG_PORT} dbname={PG_DB} user={PG_USER} password={PG_PASSWORD}"


def upsert_transaction(conn, txn: dict) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO transactions(event_id, created_at, customer_id, counterparty_id, merchant_id, amount, currency, channel, country)
            VALUES (%(event_id)s, %(created_at)s, %(customer_id)s, %(counterparty_id)s, %(merchant_id)s, %(amount)s, %(currency)s, %(channel)s, %(country)s)
            ON CONFLICT (event_id) DO NOTHING
            """,
            txn,
        )


def insert_case(conn, case: dict) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO cases(case_id, created_at, updated_at, status, customer_id, severity, title, summary)
            VALUES (%(case_id)s, %(created_at)s, %(updated_at)s, %(status)s, %(customer_id)s, %(severity)s, %(title)s, %(summary)s::jsonb)
            ON CONFLICT (case_id) DO NOTHING
            """,
            {**case, "summary": json.dumps(case["summary"])},
        )


def insert_alert(conn, alert: dict) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO alerts(alert_id, created_at, event_id, customer_id, rule_name, severity, reason, case_id)
            VALUES (%(alert_id)s, %(created_at)s, %(event_id)s, %(customer_id)s, %(rule_name)s, %(severity)s, %(reason)s::jsonb, %(case_id)s)
            ON CONFLICT (alert_id) DO NOTHING
            """,
            {**alert, "reason": json.dumps(alert["reason"])},
        )


def cleanup_deque(dq: deque, cutoff: datetime) -> None:
    while dq and dq[0] < cutoff:
        dq.popleft()


# ----------------------------
# Rules (MVP)
# ----------------------------
def rule_velocity(txn: dict, created_at: datetime):
    cid = txn["customer_id"]
    dq = velocity_state[cid]
    dq.append(created_at)

    cutoff = created_at - timedelta(seconds=VELOCITY_WINDOW_SECONDS)
    cleanup_deque(dq, cutoff)

    if len(dq) > VELOCITY_MAX_TXNS:
        return {
            "rule_name": "velocity",
            "severity": "HIGH",
            "reason": {
                "window_seconds": VELOCITY_WINDOW_SECONDS,
                "count_in_window": len(dq),
                "max_allowed": VELOCITY_MAX_TXNS,
            },
        }


def rule_high_amount(txn: dict, created_at: datetime):
    amt = float(txn["amount"])
    if amt >= HIGH_AMOUNT_THRESHOLD:
        return {
            "rule_name": "high_amount",
            "severity": "MEDIUM",
            "reason": {
                "amount": amt,
                "threshold": HIGH_AMOUNT_THRESHOLD,
            },
        }


def rule_loop(txn: dict, created_at: datetime):
    a = txn["customer_id"]
    b = txn["counterparty_id"]

    dq_ab = edge_state[(a, b)]
    dq_ab.append(created_at)

    cutoff = created_at - timedelta(seconds=LOOP_WINDOW_SECONDS)
    cleanup_deque(dq_ab, cutoff)

    dq_ba = edge_state[(b, a)]
    cleanup_deque(dq_ba, cutoff)

    if len(dq_ab) >= LOOP_MIN_BACK_AND_FORTH and len(dq_ba) >= LOOP_MIN_BACK_AND_FORTH:
        return {
            "rule_name": "txn_loop_back_and_forth",
            "severity": "HIGH",
            "reason": {
                "party_a": a,
                "party_b": b,
                "a_to_b_count": len(dq_ab),
                "b_to_a_count": len(dq_ba),
                "window_seconds": LOOP_WINDOW_SECONDS,
            },
        }


def emit_alert(kafka_producer: Producer, alert: dict) -> None:
    kafka_producer.produce(KAFKA_TOPIC_ALERTS, json.dumps(alert).encode("utf-8"))
    kafka_producer.poll(0)


def main():
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": "rtm-demo-monitor",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
    })
    consumer.subscribe([KAFKA_TOPIC_TXN])

    kafka_producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})

    print(f"Monitor listening on topic={KAFKA_TOPIC_TXN} ... Ctrl+C to stop")

    with psycopg.connect(pg_conninfo()) as conn:
        conn.autocommit = False

        try:
            while True:
                msg = consumer.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    print("Kafka error:", msg.error())
                    continue

                txn = json.loads(msg.value().decode("utf-8"))
                created_at = datetime.fromisoformat(txn["created_at"])

                # 1) Store transaction
                upsert_transaction(conn, txn)

                # 2) Apply rules -> build alerts (no DB writes here)
                alerts = []
                for fn in (rule_velocity, rule_high_amount, rule_loop):
                    res = fn(txn, created_at)
                    if not res:
                        continue

                    case_id = str(uuid.uuid4())
                    alert = {
                        "alert_id": str(uuid.uuid4()),
                        "case_id": case_id,
                        "created_at": now_utc().isoformat(),
                        "event_id": txn["event_id"],
                        "customer_id": txn["customer_id"],
                        "rule_name": res["rule_name"],
                        "severity": res["severity"],
                        "reason": res["reason"],
                    }
                    alerts.append(alert)

                # 3) Persist cases + alerts, then emit
                for alert in alerts:
                    case = {
                        "case_id": alert["case_id"],
                        "created_at": now_utc().isoformat(),
                        "updated_at": now_utc().isoformat(),
                        "status": "OPEN",
                        "customer_id": alert["customer_id"],
                        "severity": alert["severity"],
                        "title": f"{alert['severity']} - {alert['rule_name']}",
                        "summary": {
                            "event_id": alert["event_id"],
                            "rule_name": alert["rule_name"],
                            "reason": alert["reason"],
                        },
                    }

                    insert_case(conn, case)
                    insert_alert(conn, alert)
                    emit_alert(kafka_producer, alert)

                conn.commit()

        except KeyboardInterrupt:
            print("\nStopping monitor...")
        finally:
            consumer.close()
            kafka_producer.flush()


if __name__ == "__main__":
    main()
