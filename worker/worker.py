# Worker: takes a batch message from RabbitMQ, cleans the raw file, writes the
# result to PostgreSQL and then sends live updates through Redis.

import json
import os
import sys
import time

import pika
import psycopg2
import redis
from dotenv import load_dotenv
from prometheus_client import Counter, Gauge, Histogram, start_http_server

# Let Python find the other files in the worker folder
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from anomalies import mark_anomalies
from cleaning import clean_csv, clean_opensky, clean_weather

load_dotenv()

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATABASE_URL = os.getenv("DATABASE_URL")
RABBITMQ_URL = os.getenv("RABBITMQ_URL")
REDIS_URL = os.getenv("REDIS_URL")
MAX_ATTEMPTS = 3   # after this many failures the batch is given up

# ---- metrics (Zainab's Grafana reads these exact names) ----
batches_processed_total = Counter("batches_processed_total", "Batches finished")
batches_failed_total = Counter("batches_failed_total", "Batch attempts that failed")
batch_processing_seconds = Histogram("batch_processing_seconds", "Time per batch")
rows_written_total = Counter("rows_written_total", "Rows written to the database")
worker_busy = Gauge("worker_busy", "1 while processing a batch")

r = redis.Redis.from_url(REDIS_URL, decode_responses=True)

# Insert a position; if it already exists, update it instead (an "upsert")
POSITION_SQL = """
INSERT INTO flight_positions
 (icao24, callsign, airline, source, observed_at, lat, lon, altitude_ft,
  speed_kmh, heading, vertical_rate_fpm, on_ground, squawk, nearest_airport,
  flight_phase, is_anomaly, quality_flag, batch_id)
VALUES
 (%(icao24)s, %(callsign)s, %(airline)s, %(source)s, %(observed_at)s, %(lat)s,
  %(lon)s, %(altitude_ft)s, %(speed_kmh)s, %(heading)s, %(vertical_rate_fpm)s,
  %(on_ground)s, %(squawk)s, %(nearest_airport)s, %(flight_phase)s,
  %(is_anomaly)s, %(quality_flag)s, %(batch_id)s)
ON CONFLICT (icao24, source, observed_at) DO UPDATE SET
  callsign = EXCLUDED.callsign, airline = EXCLUDED.airline,
  lat = EXCLUDED.lat, lon = EXCLUDED.lon,
  altitude_ft = EXCLUDED.altitude_ft, speed_kmh = EXCLUDED.speed_kmh,
  heading = EXCLUDED.heading, vertical_rate_fpm = EXCLUDED.vertical_rate_fpm,
  on_ground = EXCLUDED.on_ground, squawk = EXCLUDED.squawk,
  nearest_airport = EXCLUDED.nearest_airport, flight_phase = EXCLUDED.flight_phase,
  is_anomaly = EXCLUDED.is_anomaly, quality_flag = EXCLUDED.quality_flag,
  batch_id = EXCLUDED.batch_id
"""

# Record one flagged event
ANOMALY_SQL = """
INSERT INTO anomalies
 (icao24, callsign, type, altitude_before_ft, altitude_after_ft, detected_at, batch_id)
VALUES
 (%(icao24)s, %(callsign)s, %(type)s, %(altitude_before_ft)s,
  %(altitude_after_ft)s, %(detected_at)s, %(batch_id)s)
"""

# Insert or update one airport weather reading
WEATHER_SQL = """
INSERT INTO airport_weather (airport, observed_at, temperature_c, wind_kmh, gust_kmh)
VALUES (%(airport)s, %(observed_at)s, %(temperature_c)s, %(wind_kmh)s, %(gust_kmh)s)
ON CONFLICT (airport, observed_at) DO UPDATE SET
  temperature_c = EXCLUDED.temperature_c,
  wind_kmh = EXCLUDED.wind_kmh, gust_kmh = EXCLUDED.gust_kmh
"""


def load_last_positions(rows):
    """Get each plane's previous position from Redis, for anomaly checks."""
    last = {}
    for row in rows:
        raw = r.get("last:" + row["icao24"])
        if raw:
            last[row["icao24"]] = json.loads(raw)
    return last


def save_last_positions(rows):
    """Keep the newest position per plane (older batches never overwrite newer)."""
    for row in rows:
        key = "last:" + row["icao24"]
        raw = r.get(key)
        if raw and json.loads(raw)["observed_at"] >= row["observed_at"]:
            continue
        # ex=3600 means the value expires after one hour
        r.set(key, json.dumps({"observed_at": row["observed_at"],
                               "altitude_ft": row["altitude_ft"]}), ex=3600)


def process(msg, conn):
    """Clean the file and write everything in ONE transaction. Returns the live event."""
    batch_id, source = msg["batch_id"], msg["source"]
    path = os.path.join(BASE_DIR, msg["file_path"])

    # Pick the cleaning function that matches the data source
    if source == "opensky":
        rows, read, rejected = clean_opensky(path)
    elif source == "csv":
        rows, read, rejected = clean_csv(path)
    elif source == "weather":
        rows, read, rejected = clean_weather(path)
    else:
        raise ValueError("unknown source: " + str(source))

    # Anomaly checks apply only to flight data, not weather
    anomalies = []
    if source != "weather":
        anomalies = mark_anomalies(rows, load_last_positions(rows))

    with conn, conn.cursor() as cur:  # commits at the end, rolls back on error
        if source == "weather":
            for row in rows:
                cur.execute(WEATHER_SQL, row)
        else:
            for row in rows:
                row["batch_id"] = batch_id
                cur.execute(POSITION_SQL, row)
            # Remove this batch's old anomalies so a rerun does not duplicate them
            cur.execute("DELETE FROM anomalies WHERE batch_id = %s", (batch_id,))
            for a in anomalies:
                a["batch_id"] = batch_id
                cur.execute(ANOMALY_SQL, a)
        # Mark the batch as done and record the row counts
        cur.execute(
            "UPDATE batches SET status='done', rows_read=%s, rows_written=%s, "
            "rows_rejected=%s, error=NULL, finished_at=now() WHERE batch_id=%s",
            (read, len(rows), rejected, batch_id),
        )
    rows_written_total.inc(len(rows))
    return source, rows, anomalies


def publish_live(source, rows, anomalies):
    """After the commit: tell the browsers. A Redis problem must not fail the batch."""
    try:
        if source != "weather":
            save_last_positions(rows)
            r.publish("flights.live", json.dumps({"positions": rows, "anomalies": anomalies}))
    except Exception as e:
        print("Redis publish failed (data is safe in the database):", e)


def on_message(ch, method, props, body):
    """Runs once for every message received from the queue."""
    msg = json.loads(body)
    batch_id = msg["batch_id"]
    started = time.time()
    worker_busy.set(1)
    conn = psycopg2.connect(DATABASE_URL)
    attempts = 0
    try:
        # count the attempt in its own committed step, so it survives a crash
        with conn, conn.cursor() as cur:
            cur.execute(
                "UPDATE batches SET status='processing', attempts=attempts+1 "
                "WHERE batch_id=%s RETURNING attempts", (batch_id,))
            attempts = cur.fetchone()[0]

        source, rows, anomalies = process(msg, conn)
        ch.basic_ack(delivery_tag=method.delivery_tag)  # ack ONLY after the commit
        batches_processed_total.inc()
        batch_processing_seconds.observe(time.time() - started)
        print(f"Batch {batch_id} done: {len(rows)} rows, {len(anomalies)} anomalies")
        publish_live(source, rows, anomalies)

    except Exception as e:
        batches_failed_total.inc()
        print(f"Batch {batch_id} failed (attempt {attempts}): {e}")
        try:
            conn.rollback()
            # Status is 'failed' on the last attempt, otherwise back to 'pending'
            final = attempts >= MAX_ATTEMPTS
            with conn, conn.cursor() as cur:
                cur.execute("UPDATE batches SET status=%s, error=%s WHERE batch_id=%s",
                            ("failed" if final else "pending", str(e)[:500], batch_id))
        except Exception as e2:
            print("Could not record the error:", e2)
        if attempts >= MAX_ATTEMPTS:
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)  # to dead-letter queue
        else:
            time.sleep(2)
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)   # try again
    finally:
        conn.close()
        worker_busy.set(0)


def main():
    # Serve the metrics that Prometheus collects
    try:
        start_http_server(int(os.getenv("METRICS_PORT", "8000")))
    except OSError:
        print("Metrics port busy, running without metrics")

    mq = pika.BlockingConnection(pika.URLParameters(RABBITMQ_URL))
    ch = mq.channel()
    # Set up the dead-letter exchange and queue for batches that keep failing
    ch.exchange_declare(exchange="batches.dead.x", exchange_type="fanout", durable=True)
    ch.queue_declare(queue="batches.dead", durable=True)
    ch.queue_bind(queue="batches.dead", exchange="batches.dead.x")
    # The main queue that the ingestor publishes to
    ch.queue_declare(queue="batches.raw", durable=True,
                     arguments={"x-dead-letter-exchange": "batches.dead.x"})
    ch.basic_qos(prefetch_count=1)  # one batch at a time per worker
    ch.basic_consume(queue="batches.raw", on_message_callback=on_message)
    print("Worker ready, waiting for batches...")
    ch.start_consuming()


if __name__ == "__main__":
    main()
