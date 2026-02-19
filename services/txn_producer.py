import json
import time
import uuid
import random
from datetime import datetime, timezone
from confluent_kafka import Producer

from services.config import KAFKA_BOOTSTRAP, KAFKA_TOPIC_TXN

CUSTOMERS = [f"C{n:04d}" for n in range(1, 31)]
MERCHANTS = [f"M{n:03d}" for n in range(1, 11)]
COUNTRIES = ["GB", "IN", "AE", "US", "DE", "FR"]
CHANNELS = ["CARD_PRESENT", "CARD_NOT_PRESENT", "BANK_TRANSFER", "WALLET"]

def make_txn():
    # Create occasional "loops" by biasing counterparties
    customer = random.choice(CUSTOMERS)
    counterparty = random.choice(CUSTOMERS)
    if random.random() < 0.08:
        # small cluster loop
        counterparty = random.choice(["C0007", "C0008", "C0009"])
        customer = random.choice(["C0007", "C0008", "C0009"])
    if customer == counterparty:
        counterparty = random.choice([c for c in CUSTOMERS if c != customer])

    amt = round(random.random() * 900, 2)
    if random.random() < 0.04:  # spike
        amt = round(900 + random.random() * 1500, 2)

    return {
        "event_id": str(uuid.uuid4()),
        "created_at": datetime.now(timezone.utc).isoformat(),
        "customer_id": customer,
        "counterparty_id": counterparty,
        "merchant_id": random.choice(MERCHANTS),
        "amount": amt,
        "currency": "GBP",
        "channel": random.choice(CHANNELS),
        "country": random.choice(COUNTRIES),
    }

def delivery_report(err, msg):
    if err:
        print(f"Delivery failed: {err}")
    else:
        pass

def main():
    p = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})
    print(f"Producing to {KAFKA_BOOTSTRAP} topic={KAFKA_TOPIC_TXN} ... Ctrl+C to stop")
    try:
        while True:
            txn = make_txn()
            p.produce(KAFKA_TOPIC_TXN, json.dumps(txn).encode("utf-8"), callback=delivery_report)
            p.poll(0)
            time.sleep(0.15)  # ~6-7 txns/sec
    except KeyboardInterrupt:
        print("\nStopping producer...")
    finally:
        p.flush()

if __name__ == "__main__":
    main()
