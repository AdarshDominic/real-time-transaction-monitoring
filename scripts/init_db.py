import psycopg
from services.config import PG_HOST, PG_PORT, PG_DB, PG_USER, PG_PASSWORD

DDL = '''
CREATE TABLE IF NOT EXISTS transactions (
  event_id        TEXT PRIMARY KEY,
  created_at      TIMESTAMPTZ NOT NULL,
  customer_id     TEXT NOT NULL,
  counterparty_id TEXT NOT NULL,
  merchant_id     TEXT NOT NULL,
  amount          NUMERIC(12,2) NOT NULL,
  currency        TEXT NOT NULL,
  channel         TEXT NOT NULL,
  country         TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS alerts (
  alert_id        TEXT PRIMARY KEY,
  created_at      TIMESTAMPTZ NOT NULL,
  event_id        TEXT NOT NULL REFERENCES transactions(event_id),
  customer_id     TEXT NOT NULL,
  rule_name       TEXT NOT NULL,
  severity        TEXT NOT NULL,
  reason          JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_alerts_created_at ON alerts(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_txn_created_at ON transactions(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_txn_customer ON transactions(customer_id, created_at DESC);
'''

def main():
    conninfo = f"host={PG_HOST} port={PG_PORT} dbname={PG_DB} user={PG_USER} password={PG_PASSWORD}"
    with psycopg.connect(conninfo) as conn:
        with conn.cursor() as cur:
            cur.execute(DDL)
        conn.commit()
    print("DB initialized ✅")

if __name__ == "__main__":
    main()
