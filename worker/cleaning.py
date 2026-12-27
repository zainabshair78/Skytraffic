# Cleaning: reads a raw file, validates it, standardises values, converts units,
# removes duplicates and adds extra details.

import csv
import json
import math
import os
from datetime import datetime, timedelta, timezone

from reference import enrich_rows

# Box for Pakistan
LAT_MIN, LAT_MAX = 23.5, 37.1
LON_MIN, LON_MAX = 60.9, 77.8

PKT = timedelta(hours=5)  # CSV times are in Pakistan time


# ---------- small helper functions ----------

def to_float(value):
    """Turn text into a number, or None if empty/invalid."""
    try:
        if value is None or str(value).strip() == "":
            return None
        return float(value)
    except ValueError:
        return None


def clean_callsign(text):
    """Remove extra spaces and use capital letters (empty becomes None)."""
    if text is None:
        return None
    text = text.strip().upper()
    return text or None


# Unit conversions: each one keeps None as None, so missing values are not guessed

def ms_to_kmh(v):
    return None if v is None else round(v * 3.6, 1)


def knots_to_kmh(v):
    return None if v is None else round(v * 1.852, 1)


def meters_to_feet(v):
    return None if v is None else round(v / 0.3048)


def ms_to_fpm(v):
    """Metres per second to feet per minute."""
    return None if v is None else round(v * 196.85)


def unix_to_utc_iso(ts):
    """Convert a Unix timestamp (seconds) to UTC text."""
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def pkt_to_utc_iso(text):
    """Convert Pakistan time to UTC by subtracting 5 hours."""
    local = datetime.strptime(text.strip(), "%Y-%m-%dT%H:%M:%S")
    return (local - PKT).strftime("%Y-%m-%dT%H:%M:%SZ")


def inside_box(lat, lon):
    """Check that a position is inside the Pakistan box."""
    return LAT_MIN <= lat <= LAT_MAX and LON_MIN <= lon <= LON_MAX


def in_range(row):
    """Step 4: runs AFTER unit conversion."""
    alt, spd, vr = row["altitude_ft"], row["speed_kmh"], row["vertical_rate_fpm"]
    # Reject impossible altitude, speed or vertical rate
    if alt is not None and not (-300 <= alt <= 60000):
        return False
    if spd is not None and spd > 1300:
        return False
    if vr is not None and abs(vr) > 15000:
        return False
    return True


def flight_phase(row):
    """Label the flight as ground, climb, descent or cruise."""
    if row["on_ground"]:
        return "ground"
    vr = row["vertical_rate_fpm"]
    if vr is None:
        return None
    if vr > 500:
        return "climb"
    if vr < -500:
        return "descent"
    return "cruise"


def haversine_km(lat1, lon1, lat2, lon2):
    """Distance in km between two points on the Earth (haversine formula)."""
    r = 6371   # Earth's radius in km
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = p2 - p1
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def remove_duplicates(rows):
    """Keep one row for each plane, source and time."""
    seen = {}
    for row in rows:
        key = (row["icao24"], row["source"], row["observed_at"])
        seen[key] = row  # same key = keep only one
    return list(seen.values())


# ---------- cleaning the three file types ----------

def clean_opensky(path):
    """Returns (clean_rows, rows_read, rows_rejected)."""
    with open(path) as f:
        data = json.load(f)

    states = data.get("states") or []
    rows, rejected = [], 0

    # Each state is a list, so values are read by their position number
    for s in states:
        icao24 = (s[0] or "").strip().lower()
        lon, lat = s[5], s[6]

        # Step 1: validate
        if not icao24 or lat is None or lon is None or not inside_box(lat, lon):
            rejected += 1
            continue
        ts = s[3] if s[3] is not None else s[4]  # time_position, else last_contact
        if ts is None:
            rejected += 1
            continue

        # Steps 2 and 3: standardise and convert
        row = {
            "icao24": icao24,
            "callsign": clean_callsign(s[1]),
            "source": "opensky",
            "observed_at": unix_to_utc_iso(ts),
            "lat": lat,
            "lon": lon,
            "altitude_ft": meters_to_feet(s[7]),
            "speed_kmh": ms_to_kmh(s[9]),
            "heading": s[10],
            "vertical_rate_fpm": ms_to_fpm(s[11]),
            "on_ground": bool(s[8]),
            "squawk": s[14],
            "quality_flag": None,
        }
        # Keep the row but flag the missing value
        if row["altitude_ft"] is None:
            row["quality_flag"] = "missing_altitude"

        # Step 4: range check
        if not in_range(row):
            rejected += 1
            continue

        row["flight_phase"] = flight_phase(row)
        rows.append(row)

    # Step 5: remove duplicates, then step 6: enrich
    rows = remove_duplicates(rows)
    enrich_rows(rows)
    return rows, len(states), rejected


def clean_csv(path):
    """Returns (clean_rows, rows_read, rejected). Altitude in feet, speed in knots."""
    rows, rejected, total = [], 0, 0

    with open(path, newline="") as f:
        # DictReader reads each line using the column names in the header
        for r in csv.DictReader(f):
            total += 1
            icao24 = (r.get("icao24") or "").strip().lower()
            lat, lon = to_float(r.get("lat")), to_float(r.get("lon"))

            if not icao24 or lat is None or lon is None or not inside_box(lat, lon):
                rejected += 1
                continue
            # Reject the row if the time is missing or badly written
            try:
                observed = pkt_to_utc_iso(r["time"])
            except (ValueError, KeyError, TypeError):
                rejected += 1
                continue

            alt = to_float(r.get("alt_ft"))  # already feet
            row = {
                "icao24": icao24,
                "callsign": clean_callsign(r.get("callsign")),
                "source": "csv",
                "observed_at": observed,
                "lat": lat,
                "lon": lon,
                "altitude_ft": None if alt is None else round(alt),
                "speed_kmh": knots_to_kmh(to_float(r.get("speed_kt"))),
                # The CSV file does not provide these values
                "heading": None,
                "vertical_rate_fpm": None,
                "on_ground": None,
                "squawk": None,
                "quality_flag": None,
            }
            if row["altitude_ft"] is None:
                row["quality_flag"] = "missing_altitude"  # we never guess

            if not in_range(row):
                rejected += 1
                continue

            row["flight_phase"] = flight_phase(row)
            rows.append(row)

    rows = remove_duplicates(rows)
    enrich_rows(rows)
    return rows, total, rejected


def clean_weather(path):
    """Open-Meteo file -> one weather row. Wind m/s -> km/h."""
    # The airport code is part of the file name, e.g. weather_OPLA_1704.json
    airport = os.path.basename(path).split("_")[1]
    with open(path) as f:
        data = json.load(f)
    cur = data.get("current") or {}
    t = cur.get("time")
    # Without a time the reading is rejected
    if not t:
        return [], 1, 1
    observed = datetime.strptime(t, "%Y-%m-%dT%H:%M").strftime("%Y-%m-%dT%H:%M:%SZ")
    row = {
        "airport": airport,
        "observed_at": observed,
        "temperature_c": cur.get("temperature_2m"),
        "wind_kmh": ms_to_kmh(cur.get("wind_speed_10m")),
        "gust_kmh": ms_to_kmh(cur.get("wind_gusts_10m")),
    }
    return [row], 1, 0
