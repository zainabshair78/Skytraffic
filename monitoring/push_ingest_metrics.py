"""
Runs right after every ingestor run (see docker-compose.yml).
The ingestor exits too fast for Prometheus to scrape, so it pushes to Pushgateway:
  ingestor_runs_total                  total ingestor runs (Counter, +1 every run)
  ingestor_last_run_timestamp_seconds  Unix time of the last ingestor run (Gauge)
  ingestor_batches{source,status}      batches per source and status (Gauge)
"""
import os
import time

import psycopg2
from dotenv import load_dotenv
from prometheus_client import CollectorRegistry, Counter, Gauge, push_to_gateway

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://sky:sky@postgres:5432/skytraffic")
GATEWAY = os.getenv("PUSHGATEWAY", "pushgateway:9091")
COUNT_FILE = "/tmp/ingestor_runs.count"


def increment_runs(counter):
    """Increment the run counter by 1 every time this script runs."""
    previous = 0
    if os.path.exists(COUNT_FILE):
        with open(COUNT_FILE, "r", encoding="utf-8") as f:
            previous = int(f.read().strip() or 0)

    if previous > 0:
        counter.inc(previous)
    counter.inc()  # +1 for this run

    total = previous + 1
    with open(COUNT_FILE, "w", encoding="utf-8") as f:
        f.write(str(total))
    return total


def main():
    registry = CollectorRegistry()
    runs = Counter("ingestor_runs_total", "Total number of ingestor runs", registry=registry)
    last_run = Gauge("ingestor_last_run_timestamp_seconds",
                     "Unix time of the last ingestor run", registry=registry)
    batches = Gauge("ingestor_batches", "Batches in the batches table",
                    ["source", "status"], registry=registry)

    total_runs = increment_runs(runs)
    last_run.set(time.time())

    conn = psycopg2.connect(DATABASE_URL)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT source, status, count(*) FROM batches GROUP BY source, status")
            for source, status, n in cur.fetchall():
                batches.labels(source, status).set(n)
    finally:
        conn.close()

    push_to_gateway(GATEWAY, job="ingestor", registry=registry)
    print(f"Pushed ingestor metrics to {GATEWAY} (runs={total_runs})")


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print("Could not push ingestor metrics:", e)
