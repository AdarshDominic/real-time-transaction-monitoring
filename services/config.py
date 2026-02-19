import os
from dotenv import load_dotenv

load_dotenv()

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC_TXN = os.getenv("KAFKA_TOPIC_TXN", "txn_raw")
KAFKA_TOPIC_ALERTS = os.getenv("KAFKA_TOPIC_ALERTS", "alerts")

PG_HOST = os.getenv("PG_HOST", "localhost")
PG_PORT = int(os.getenv("PG_PORT", "5432"))
PG_DB = os.getenv("PG_DB", "rtm")
PG_USER = os.getenv("PG_USER", "rtm")
PG_PASSWORD = os.getenv("PG_PASSWORD", "rtm")

# ---- Rule thresholds (demo defaults) ----
VELOCITY_WINDOW_SECONDS = int(os.getenv("VELOCITY_WINDOW_SECONDS", "60"))
VELOCITY_MAX_TXNS = int(os.getenv("VELOCITY_MAX_TXNS", "8"))

HIGH_AMOUNT_THRESHOLD = float(os.getenv("HIGH_AMOUNT_THRESHOLD", "750.0"))

LOOP_WINDOW_SECONDS = int(os.getenv("LOOP_WINDOW_SECONDS", "180"))
LOOP_MIN_BACK_AND_FORTH = int(os.getenv("LOOP_MIN_BACK_AND_FORTH", "3"))
