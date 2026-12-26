"""
SkyTraffic API (serving side).

Two jobs:
  1. REST endpoints that read the clean data from PostgreSQL (used by the map
     when the page opens, and by the demo buttons).
  2. A WebSocket (/ws). A background task listens to the Redis channel
     "flights.live" (the workers publish there after every committed batch) and
     pushes each event to every connected browser straight away.

Run (inside the container):  uvicorn api.main:app --host 0.0.0.0 --port 8000
"""
import asyncio
import csv
import json
import os
import random
import shutil
import time
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime, timedelta, timezone

import pika
import psycopg2
import psycopg2.extras
import psycopg2.pool
import redis.asyncio as aioredis
from fastapi import FastAPI, HTTPException, Query, Response, WebSocket
from fastapi.concurrency import run_in_threadpool
from fastapi.middleware.cors import CORSMiddleware
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
STAGING_DIR = os.path.join(BASE_DIR, "staging", "raw")
INBOX_DIR = os.path.join(BASE_DIR, "inbox")
DONE_DIR = os.path.join(INBOX_DIR, "done")
SAMPLE_FILE = os.path.join(BASE_DIR, "samples", "opensky_sample.json")

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://sky:sky@postgres:5432/skytraffic")
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@rabbitmq:5672/")
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
REGION = os.getenv("REGION", "pakistan").lower()
MOCK_MODE = os.getenv("MOCK_MODE", "false").lower() == "true"

# Same boxes as the ingestor (ingest.py), so the map shows the region that is collected.
REGIONS = {
    "pakistan": {"label": "Pakistan", "lamin": 23.5, "lomin": 60.9, "lamax": 37.1, "lomax": 77.8},
    "gulf": {"label": "Gulf", "lamin": 22.0, "lomin": 47.0, "lamax": 30.0, "lomax": 57.0},
}
FRESH_MINUTES = 30  # a plane stays on the map until its last position is this old

LIVE_CHANNEL = "flights.live"  # the contract with the workers (worker.py publish_live)

# ---------------------------------------------------------------- metrics
WS_CLIENTS = Gauge("api_websocket_clients", "Browsers connected over WebSocket")
EVENTS_PUSHED = Counter("api_events_pushed_total", "Redis events forwarded to browsers")
DEMO_ACTIONS = Counter("api_demo_actions_total", "Demo button presses", ["action"])

# ---------------------------------------------------------------- SQL
CURRENT_SQL = """
WITH ref AS (SELECT source, max(observed_at) AS t FROM flight_positions GROUP BY source)
SELECT DISTINCT ON (p.icao24)
       p.icao24, p.callsign, p.airline, p.source, p.observed_at, p.lat, p.lon,
       p.altitude_ft, p.speed_kmh, p.heading, p.vertical_rate_fpm, p.on_ground,
       p.squawk, p.nearest_airport, p.flight_phase, p.is_anomaly, p.quality_flag
FROM flight_positions p JOIN ref r ON r.source = p.source
WHERE p.observed_at >= r.t - make_interval(mins => %(minutes)s)
ORDER BY p.icao24, p.observed_at DESC
"""

TRAILS_SQL = """
WITH ref AS (SELECT source, max(observed_at) AS t FROM flight_positions GROUP BY source),
recent AS (
    SELECT p.icao24, p.lat, p.lon, p.altitude_ft, p.observed_at,
           row_number() OVER (PARTITION BY p.icao24 ORDER BY p.observed_at DESC) AS rn
    FROM flight_positions p JOIN ref r ON r.source = p.source
    WHERE p.observed_at >= r.t - make_interval(mins => %(minutes)s)
)
SELECT icao24, lat, lon, altitude_ft, observed_at
FROM recent WHERE rn <= %(points)s
ORDER BY icao24, observed_at
"""

HISTORY_SQL = """
SELECT * FROM (
    SELECT observed_at, lat, lon, altitude_ft, speed_kmh, vertical_rate_fpm, is_anomaly
    FROM flight_positions WHERE icao24 = %(icao24)s
    ORDER BY observed_at DESC LIMIT %(limit)s
) x ORDER BY observed_at
"""

ANOMALIES_SQL = """
SELECT id, icao24, callsign, type, altitude_before_ft, altitude_after_ft, detected_at, batch_id
FROM anomalies ORDER BY detected_at DESC, id DESC LIMIT %(limit)s
"""

ANOMALY_COUNT_SQL = """
SELECT count(*) AS n FROM anomalies
WHERE detected_at >= (SELECT max(detected_at) FROM anomalies) - interval '24 hours'
"""

BATCH_COUNTS_SQL = "SELECT status, count(*) AS n FROM batches GROUP BY status"

BATCHES_SQL = """
SELECT batch_id, source, file_path, status, rows_read, rows_written, rows_rejected,
       attempts, error, created_at, finished_at
FROM batches ORDER BY batch_id DESC LIMIT %(limit)s
"""

ROWS_STORED_SQL = "SELECT coalesce(sum(rows_written), 0) AS n FROM batches WHERE status = 'done'"

WEATHER_SQL = """
SELECT DISTINCT ON (w.airport) w.airport, a.name, a.latitude, a.longitude,
       w.observed_at, w.temperature_c, w.wind_kmh, w.gust_kmh
FROM airport_weather w LEFT JOIN airports a ON a.icao_code = w.airport
ORDER BY w.airport, w.observed_at DESC
"""

AIRPORTS_SQL = """
SELECT icao_code, name, latitude, longitude, country FROM airports
WHERE latitude BETWEEN %(lamin)s AND %(lamax)s AND longitude BETWEEN %(lomin)s AND %(lomax)s
ORDER BY icao_code
"""

QUEUE_BATCH_SQL = (
    "INSERT INTO batches (source, file_path, status) VALUES (%s, %s, 'pending') "
    "ON CONFLICT (file_path) DO NOTHING RETURNING batch_id"
)

# Safe to run on every start: they only add what is missing (db/init.sql has the same ones).
INDEX_SQL = [
    "CREATE INDEX IF NOT EXISTS idx_positions_observed ON flight_positions (observed_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_positions_icao_time ON flight_positions (icao24, observed_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_positions_source_time ON flight_positions (source, observed_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_anomalies_detected ON anomalies (detected_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_anomalies_batch ON anomalies (batch_id)",
    "CREATE INDEX IF NOT EXISTS idx_batches_status ON batches (status)",
]

# ---------------------------------------------------------------- database helpers
pool = None


def open_pool():
    """Connect with retries (the database may still be starting)."""
    global pool
    for attempt in range(30):
        try:
            pool = psycopg2.pool.ThreadedConnectionPool(1, 20, DATABASE_URL)
            return
        except psycopg2.OperationalError as e:
            print(f"Database not ready yet ({e}); retrying...")
            time.sleep(2)
    raise RuntimeError("Could not connect to the database")


@contextmanager
def connection():
    conn = pool.getconn()
    try:
        yield conn
    finally:
        conn.rollback()  # never leave a transaction open
        pool.putconn(conn)


def query(sql, params=None):
    with connection() as conn, conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(sql, params or {})
        return [dict(r) for r in cur.fetchall()]


def current_flights(minutes=FRESH_MINUTES):
    return query(CURRENT_SQL, {"minutes": int(minutes)})


def prepare_database():
    """Add indexes and fill the airports / airlines tables from the two reference files."""
    with connection() as conn, conn.cursor() as cur:
        for stmt in INDEX_SQL:
            cur.execute(stmt)
        conn.commit()

        cur.execute("SELECT count(*) FROM airports")
        if cur.fetchone()[0] == 0:
            rows = load_airports_file(os.path.join(INBOX_DIR, "airports.csv"))
            if rows:
                psycopg2.extras.execute_values(
                    cur,
                    "INSERT INTO airports (icao_code, name, latitude, longitude, country) "
                    "VALUES %s ON CONFLICT DO NOTHING", rows)
                print(f"Loaded {len(rows)} airports")
        cur.execute("SELECT count(*) FROM airlines")
        if cur.fetchone()[0] == 0:
            rows = load_airlines_file(os.path.join(INBOX_DIR, "airlines.dat"))
            if rows:
                psycopg2.extras.execute_values(
                    cur,
                    "INSERT INTO airlines (icao_prefix, name, country) "
                    "VALUES %s ON CONFLICT DO NOTHING", rows)
                print(f"Loaded {len(rows)} airlines")
        conn.commit()


def load_airports_file(path):
    """Large and medium airports only, same rule as worker/reference.py."""
    if not os.path.exists(path):
        return []
    found = {}
    with open(path, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            if r.get("type") not in ("large_airport", "medium_airport"):
                continue
            code = r.get("icao_code") or r.get("gps_code") or r.get("ident")
            try:
                lat, lon = float(r["latitude_deg"]), float(r["longitude_deg"])
            except (ValueError, KeyError):
                continue
            if code:
                found.setdefault(code, (code, r["name"], lat, lon, r["iso_country"]))
    return list(found.values())


def load_airlines_file(path):
    """OpenFlights columns: id, name, alias, iata, icao, callsign, country, active."""
    if not os.path.exists(path):
        return []
    found = {}
    with open(path, newline="", encoding="utf-8") as f:
        for row in csv.reader(f):
            if len(row) < 8:
                continue
            name, icao, country, active = row[1], row[4], row[6], row[7]
            if len(icao) == 3 and icao.isalpha() and active == "Y":
                found.setdefault(icao.upper(), (icao.upper(), name, country))
    return list(found.values())


# ---------------------------------------------------------------- WebSocket hub
class Hub:
    """Keeps the open browser connections and sends one message to all of them."""

    def __init__(self):
        self.clients = set()

    async def connect(self, ws):
        await ws.accept()
        self.clients.add(ws)
        WS_CLIENTS.set(len(self.clients))

    def disconnect(self, ws):
        self.clients.discard(ws)
        WS_CLIENTS.set(len(self.clients))

    async def _send(self, ws, text):
        try:
            await asyncio.wait_for(ws.send_text(text), timeout=5)
        except Exception:
            self.disconnect(ws)

    async def broadcast(self, text):
        if self.clients:
            await asyncio.gather(*(self._send(ws, text) for ws in list(self.clients)))


hub = Hub()
state = {"last_event_at": None, "redis_ok": False}


async def redis_listener():
    """Forward every Redis 'flights.live' message to all browsers. Reconnects on errors."""
    while True:
        client = None
        try:
            client = aioredis.from_url(REDIS_URL, decode_responses=True)
            pubsub = client.pubsub()
            await pubsub.subscribe(LIVE_CHANNEL)
            state["redis_ok"] = True
            print("Listening on Redis channel", LIVE_CHANNEL)
            async for message in pubsub.listen():
                if message.get("type") != "message":
                    continue
                try:
                    payload = json.loads(message["data"])
                except ValueError:
                    continue
                event = {
                    "type": "batch",
                    "sent_at": datetime.now(timezone.utc).isoformat(),
                    "positions": payload.get("positions", []),
                    "anomalies": payload.get("anomalies", []),
                }
                state["last_event_at"] = event["sent_at"]
                EVENTS_PUSHED.inc()
                await hub.broadcast(json.dumps(event))
        except asyncio.CancelledError:
            raise
        except Exception as e:
            state["redis_ok"] = False
            print("Redis listener error, retrying in 2 s:", e)
            await asyncio.sleep(2)
        finally:
            if client is not None:
                try:
                    await client.aclose()
                except Exception:
                    pass


@asynccontextmanager
async def lifespan(app):
    await run_in_threadpool(open_pool)
    try:
        await run_in_threadpool(prepare_database)
    except Exception as e:  # the API must still start; the map just has fewer extras
        print("prepare_database failed:", e)
    task = asyncio.create_task(redis_listener())
    yield
    task.cancel()


app = FastAPI(title="SkyTraffic API", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


# ---------------------------------------------------------------- REST: reading data
@app.get("/health")
def health():
    return {"status": "ok", "redis_listener": state["redis_ok"], "ws_clients": len(hub.clients)}


@app.get("/metrics")
def metrics():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/config")
def config():
    box = REGIONS.get(REGION, REGIONS["pakistan"])
    return {"region": REGION, "label": box["label"], "mock_mode": MOCK_MODE,
            "fresh_minutes": FRESH_MINUTES,
            "bbox": {k: box[k] for k in ("lamin", "lomin", "lamax", "lomax")}}


@app.get("/flights")
def flights(minutes: int = Query(FRESH_MINUTES, ge=1, le=1440)):
    """Latest position of every plane seen recently (the map loads this when it opens)."""
    return {"flights": current_flights(minutes)}


@app.get("/trails")
def trails(minutes: int = Query(60, ge=1, le=1440), points: int = Query(8, ge=2, le=50)):
    rows = query(TRAILS_SQL, {"minutes": minutes, "points": points})
    out = {}
    for r in rows:
        out.setdefault(r["icao24"], []).append(
            [r["observed_at"].isoformat(), r["lat"], r["lon"], r["altitude_ft"]])
    return {"trails": out}


@app.get("/flights/{icao24}/history")
def history(icao24: str, limit: int = Query(12, ge=2, le=200)):
    return {"icao24": icao24.lower(),
            "history": query(HISTORY_SQL, {"icao24": icao24.lower(), "limit": limit})}


@app.get("/anomalies")
def anomalies(limit: int = Query(50, ge=1, le=500)):
    return {"anomalies": query(ANOMALIES_SQL, {"limit": limit})}


@app.get("/stats")
def stats():
    flights_now = current_flights()
    airborne = [f for f in flights_now if f["on_ground"] is not True]
    altitudes = [f["altitude_ft"] for f in airborne if f["altitude_ft"] is not None]
    counts = {r["status"]: r["n"] for r in query(BATCH_COUNTS_SQL)}
    return {
        "in_air": len(airborne),
        "on_ground": len(flights_now) - len(airborne),
        "anomalies_24h": query(ANOMALY_COUNT_SQL)[0]["n"],
        "avg_altitude_ft": round(sum(altitudes) / len(altitudes)) if altitudes else None,
        "batches": counts,
        "rows_stored": int(query(ROWS_STORED_SQL)[0]["n"]),
        "ws_clients": len(hub.clients),
    }


@app.get("/batches")
def batches(limit: int = Query(20, ge=1, le=200)):
    """The batch log: handy in the viva to show that no batch is lost when a worker is killed."""
    return {"batches": query(BATCHES_SQL, {"limit": limit})}


@app.get("/weather")
def weather():
    return {"weather": query(WEATHER_SQL)}


@app.get("/airports")
def airports():
    box = REGIONS.get(REGION, REGIONS["pakistan"])
    params = {k: box[k] for k in ("lamin", "lomin", "lamax", "lomax")}
    return {"airports": query(AIRPORTS_SQL, params)}


# ---------------------------------------------------------------- WebSocket
@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await hub.connect(ws)
    try:
        await ws.send_text(json.dumps({"type": "hello", "region": REGION,
                                       "clients": len(hub.clients)}))
        while True:
            await ws.receive_text()  # we expect nothing; this call notices a disconnect
    except Exception:
        pass
    finally:
        hub.disconnect(ws)


# ---------------------------------------------------------------- demo buttons
# Both buttons do what the ingestor does for a new file (stage it, add a batches row,
# send one RabbitMQ message). The workers then process it like any other batch.
def today_folder():
    folder = os.path.join(STAGING_DIR, datetime.now().strftime("%Y-%m-%d"))
    os.makedirs(folder, exist_ok=True)
    return folder


def queue_batch(source, file_path):
    """Same steps and message format as ingestor/ingest.py. Returns batch_id, or None if known."""
    rel_path = os.path.relpath(file_path, BASE_DIR).replace("\\", "/")
    with connection() as conn, conn.cursor() as cur:
        cur.execute(QUEUE_BATCH_SQL, (source, rel_path))
        row = cur.fetchone()
        conn.commit()
    if row is None:
        return None
    message = json.dumps({"batch_id": row[0], "source": source, "file_path": rel_path})
    mq = pika.BlockingConnection(pika.URLParameters(RABBITMQ_URL))
    try:
        channel = mq.channel()
        # must match worker.py / ingest.py exactly, or RabbitMQ refuses the declare
        channel.queue_declare(queue="batches.raw", durable=True,
                              arguments={"x-dead-letter-exchange": "batches.dead.x"})
        channel.basic_publish(exchange="", routing_key="batches.raw", body=message,
                              properties=pika.BasicProperties(delivery_mode=2))
    finally:
        mq.close()
    return row[0]


# A plane that cruises at 35,000 ft over the Balochistan desert (far from any airport),
# then loses 8,200 ft in 2 minutes: the ALTITUDE_DROP rule must fire.
# Every click uses a NEW plane id. With a fixed id, a second click within ~2 minutes would be
# compared with the first click's last position (kept in Redis) and the alert would not fire.
DEMO_START = (29.40, 63.90)
DEMO_STEP = (-0.10, 0.26)  # about 27 km per 2 minutes, i.e. 450 knots


def build_demo_csv(now_utc=None, icao24=None):
    """Messy-on-purpose CSV in the inbox format (times in PKT, feet, knots)."""
    icao24 = icao24 or f"760{random.randrange(0x1000):03x}"  # 760xxx = Pakistan's address block
    now_utc = (now_utc or datetime.now(timezone.utc)).replace(microsecond=0)
    pkt_now = now_utc + timedelta(hours=5)
    lines = ["icao24,callsign,time,lat,lon,alt_ft,speed_kt"]
    for i in range(6):
        stamp = pkt_now - timedelta(minutes=2 * (5 - i))
        lat = DEMO_START[0] + i * DEMO_STEP[0]
        lon = DEMO_START[1] + i * DEMO_STEP[1]
        alt = 35000 if i < 5 else 26800
        lines.append(f"{icao24.upper()},pia305 ,{stamp:%Y-%m-%dT%H:%M:%S},"
                     f"{lat:.4f},{lon:.4f},{alt},450")
    return "\n".join(lines) + "\n"


def submit_csv(name, text):
    """Drop a CSV into inbox/, then do the ingestor's pick-up step right away."""
    os.makedirs(DONE_DIR, exist_ok=True)
    inbox_path = os.path.join(INBOX_DIR, name)
    tmp_path = inbox_path + ".tmp"  # the ingestor only looks at *.csv, so it never sees half a file
    with open(tmp_path, "w", newline="") as f:
        f.write(text)
    os.replace(tmp_path, inbox_path)

    dest = os.path.join(today_folder(), name)
    try:
        shutil.copy2(inbox_path, dest)
        shutil.move(inbox_path, os.path.join(DONE_DIR, name))
    except FileNotFoundError:
        pass  # the ingestor picked it up in the same second; its copy is already in staging
    return queue_batch("csv", dest)


@app.post("/demo/altitude-drop")
def demo_altitude_drop():
    name = f"demo_drop_{datetime.now():%H%M%S}.csv"
    try:
        batch_id = submit_csv(name, build_demo_csv())
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Could not queue the demo file: {e}")
    DEMO_ACTIONS.labels("altitude_drop").inc()
    return {"ok": True, "batch_id": batch_id, "file": name,
            "message": "Falling-plane file queued. A worker will pick it up in a moment."}


def replay_batch(suffix=""):
    """Copy the saved OpenSky response into staging under a new name and queue it."""
    now = datetime.now()
    name = f"opensky_replay_{now:%H%M%S}{now.microsecond // 1000:03d}{suffix}.json"
    dest = os.path.join(today_folder(), name)
    shutil.copy2(SAMPLE_FILE, dest)
    return name, queue_batch("opensky", dest)


@app.post("/demo/replay")
def demo_replay():
    if not os.path.exists(SAMPLE_FILE):
        raise HTTPException(status_code=404, detail="samples/opensky_sample.json not found")
    try:
        name, batch_id = replay_batch()
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Could not queue the saved response: {e}")
    DEMO_ACTIONS.labels("replay").inc()
    return {"ok": True, "batch_id": batch_id, "file": name,
            "message": "Saved OpenSky response queued."}


@app.post("/demo/burst")
def demo_burst(n: int = Query(30, ge=1, le=200)):
    """Queue n batches at once: builds a backlog so the scaling demo is visible."""
    if not os.path.exists(SAMPLE_FILE):
        raise HTTPException(status_code=404, detail="samples/opensky_sample.json not found")
    ids = []
    try:
        for i in range(n):
            _, batch_id = replay_batch(f"_{i:03d}")
            if batch_id is not None:
                ids.append(batch_id)
    except Exception as e:
        raise HTTPException(status_code=503, detail=f"Queued {len(ids)} of {n} batches, then: {e}")
    DEMO_ACTIONS.labels("burst").inc()
    return {"ok": True, "queued": len(ids), "message": f"{len(ids)} batches queued."}
