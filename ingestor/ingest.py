# Ingestor: fetches flight and weather data and picks up CSV files, saves them
# unchanged in staging, and queues one RabbitMQ message per file for the workers.

import os
import json
import time
import shutil
from datetime import datetime

import pika
import psycopg2
import requests
from dotenv import load_dotenv

# Read settings such as passwords and URLs from the .env file
load_dotenv()

# Project folders, worked out from the location of this script
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
STAGING_DIR = os.path.join(BASE_DIR, "staging", "raw")   # raw files are kept here
INBOX_DIR = os.path.join(BASE_DIR, "inbox")              # new CSV files arrive here
DONE_DIR = os.path.join(INBOX_DIR, "done")               # CSV files already picked up
SAMPLE_FILE = os.path.join(BASE_DIR, "samples", "opensky_sample.json")

# Web addresses for OpenSky login, OpenSky flight data and weather
TOKEN_URL = "https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token"
API_URL = "https://opensky-network.org/api/states/all"
WEATHER_URL = "https://api.open-meteo.com/v1/forecast"

# Connection details for PostgreSQL and RabbitMQ
DATABASE_URL = os.getenv("DATABASE_URL")
RABBITMQ_URL = os.getenv("RABBITMQ_URL")

# Bounding boxes (min/max latitude and longitude) for each region
BOXES = {
    "pakistan": {"lamin": 23.5, "lomin": 60.9, "lamax": 37.1, "lomax": 77.8},
    "gulf": {"lamin": 22.0, "lomin": 47.0, "lamax": 30.0, "lomax": 57.0},
}

# Main airports for weather (icao code: latitude, longitude)
AIRPORTS = {
    "OPKC": (24.9065, 67.1609),   # Karachi
    "OPLA": (31.5216, 74.4036),   # Lahore
    "OPIS": (33.5607, 72.8495),   # Islamabad
    "OPPS": (33.9939, 71.5146),   # Peshawar
    "OPQT": (30.2514, 66.9378),   # Quetta
    "OPMT": (30.2032, 71.4191),   # Multan
}

# Reference files, not data batches: never queue these
REFERENCE_FILES = {"airports.csv"}

# MOCK_MODE uses a saved response instead of the live OpenSky API
MOCK_MODE = os.getenv("MOCK_MODE", "false").lower() == "true"
REGION = os.getenv("REGION", "pakistan").lower()


def today_folder():
    """Return today's staging folder, creating it if needed."""
    folder = os.path.join(STAGING_DIR, datetime.now().strftime("%Y-%m-%d"))
    os.makedirs(folder, exist_ok=True)
    return folder


def queue_batch(source, file_path):
    """Insert a batches row, then publish one message. Safe to call twice."""
    # Store a relative path with forward slashes so other containers can use it
    rel_path = os.path.relpath(file_path, BASE_DIR).replace("\\", "/")

    conn = psycopg2.connect(DATABASE_URL)
    try:
        # "with conn" commits the insert if it succeeds
        with conn, conn.cursor() as cur:
            # ON CONFLICT DO NOTHING stops the same file being recorded twice
            cur.execute(
                "INSERT INTO batches (source, file_path, status) "
                "VALUES (%s, %s, 'pending') "
                "ON CONFLICT (file_path) DO NOTHING RETURNING batch_id",
                (source, rel_path),
            )
            row = cur.fetchone()
    finally:
        conn.close()

    # No row returned means this file path already exists
    if row is None:
        print("Already queued, skipping:", rel_path)
        return

    # The message tells the worker which file to process, not the data itself
    message = json.dumps({"batch_id": row[0], "source": source, "file_path": rel_path})

    mq = pika.BlockingConnection(pika.URLParameters(RABBITMQ_URL))
    channel = mq.channel()
    # Durable queue; rejected messages are sent to the dead-letter exchange
    channel.queue_declare(queue="batches.raw", durable=True,
                          arguments={"x-dead-letter-exchange": "batches.dead.x"})
    channel.basic_publish(
        exchange="",
        routing_key="batches.raw",
        body=message,
        properties=pika.BasicProperties(delivery_mode=2),  # survives a restart
    )
    mq.close()
    print("Queued batch", row[0], rel_path)


def get_token():
    """Log in to OpenSky (OAuth2) and return an access token."""
    r = requests.post(TOKEN_URL, data={
        "grant_type": "client_credentials",
        "client_id": os.getenv("OPENSKY_CLIENT_ID"),
        "client_secret": os.getenv("OPENSKY_CLIENT_SECRET"),
    }, timeout=20)
    r.raise_for_status()   # raise an error if the login failed
    return r.json()["access_token"]


def fetch_opensky():
    """Returns the raw JSON (as text) or None if we should skip this run."""
    if MOCK_MODE:
        print("MOCK_MODE is on: using the saved sample")
        with open(SAMPLE_FILE, "r") as f:
            return f.read()

    # Request the aircraft inside the chosen region
    token = get_token()
    resp = requests.get(API_URL, params=BOXES[REGION],
                        headers={"Authorization": f"Bearer {token}"},
                        timeout=30)

    # 429 means too many requests: wait as instructed, then skip this run
    if resp.status_code == 429:
        wait = int(resp.headers.get("X-Rate-Limit-Retry-After-Seconds", 60))
        print(f"Rate limited. Waiting {wait} seconds, then stopping this run.")
        time.sleep(wait)
        return None

    resp.raise_for_status()
    print("Credits left:", resp.headers.get("X-Rate-Limit-Remaining"))
    return resp.text


def save_opensky():
    """Save the flight data to staging and queue it."""
    text = fetch_opensky()
    if text is None:
        return
    stamp = datetime.now().strftime("%H%M")   # time in the file name
    path = os.path.join(today_folder(), f"opensky_{stamp}.json")
    with open(path, "w") as f:
        f.write(text)
    print("Saved flights file:", path)
    queue_batch("opensky", path)


def save_weather():
    """Fetch, save and queue the current weather for each airport."""
    stamp = datetime.now().strftime("%H%M")
    for code, (lat, lon) in AIRPORTS.items():
        r = requests.get(WEATHER_URL, params={
            "latitude": lat,
            "longitude": lon,
            "current": "temperature_2m,wind_speed_10m,wind_gusts_10m",
            "wind_speed_unit": "ms",   # metres per second
        }, timeout=20)
        r.raise_for_status()
        # the airport code goes in the file name, the raw content stays untouched
        path = os.path.join(today_folder(), f"weather_{code}_{stamp}.json")
        with open(path, "w") as f:
            f.write(r.text)
        print("Saved weather file:", path)
        queue_batch("weather", path)


def pick_up_csv_files():
    """Move new CSV files out of the inbox and queue them."""
    if not os.path.isdir(INBOX_DIR):
        return
    os.makedirs(DONE_DIR, exist_ok=True)
    for name in sorted(os.listdir(INBOX_DIR)):
        full = os.path.join(INBOX_DIR, name)
        # Skip folders and anything that is not a CSV file
        if not (os.path.isfile(full) and name.lower().endswith(".csv")):
            continue
        if name.lower() in REFERENCE_FILES:
            continue

        # Copy to staging, then move the original so it is not picked up again
        dest = os.path.join(today_folder(), name)
        shutil.copy2(full, dest)
        shutil.move(full, os.path.join(DONE_DIR, name))
        print("Picked up CSV file:", name)
        queue_batch("csv", dest)


def main():
    # each part is separate, so one failure does not stop the others
    for step in (save_opensky, save_weather, pick_up_csv_files):
        try:
            step()
        except Exception as e:
            print(f"{step.__name__} failed: {e}")


# Run main() only when this file is executed directly
if __name__ == "__main__":
    main()
