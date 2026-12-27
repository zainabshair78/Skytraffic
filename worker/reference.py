# Reference data: loads airport and airline lists and adds the airline name
# and nearest airport to each flight row.

import csv
import math
import os

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
AIRPORTS_FILE = os.path.join(BASE_DIR, "inbox", "airports.csv")
AIRLINES_FILE = os.path.join(BASE_DIR, "inbox", "airlines.dat")

# Loaded once, then reused, so the files are not read again for every row
_airports = None
_airlines = None


def haversine_km(lat1, lon1, lat2, lon2):
    """Distance in km between two points on the Earth (haversine formula)."""
    r = 6371   # Earth's radius in km
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = p2 - p1
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def load_airports():
    """Large and medium airports only: list of (code, name, lat, lon, country)."""
    global _airports
    if _airports is not None:
        return _airports
    _airports = []
    with open(AIRPORTS_FILE, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            if r["type"] not in ("large_airport", "medium_airport"):
                continue
            # Use the first code that is available
            code = r.get("icao_code") or r.get("gps_code") or r.get("ident")
            # Skip airports with a missing or invalid position
            try:
                lat, lon = float(r["latitude_deg"]), float(r["longitude_deg"])
            except (ValueError, KeyError):
                continue
            _airports.append((code, r["name"], lat, lon, r["iso_country"]))
    return _airports


def load_airlines():
    """Dictionary: 3-letter ICAO prefix -> airline name."""
    global _airlines
    if _airlines is not None:
        return _airlines
    _airlines = {}
    with open(AIRLINES_FILE, newline="", encoding="utf-8") as f:
        for row in csv.reader(f):
            # OpenFlights columns: id, name, alias, iata, icao, callsign, country, active
            if len(row) < 8:
                continue
            name, icao, active = row[1], row[4], row[7]
            # Keep only active airlines with a valid 3-letter code
            if len(icao) != 3 or not icao.isalpha() or active != "Y":
                continue
            _airlines.setdefault(icao.upper(), name)  # first match wins
    return _airlines


def nearest_airport(lat, lon, max_km=50):
    """Code of the closest airport within max_km, otherwise None."""
    best_code, best_dist = None, None
    # Check every airport and remember the closest one
    for code, _name, a_lat, a_lon, _country in load_airports():
        d = haversine_km(lat, lon, a_lat, a_lon)
        if best_dist is None or d < best_dist:
            best_code, best_dist = code, d
    if best_dist is not None and best_dist <= max_km:
        return best_code
    return None


def airline_for(callsign):
    """Find the airline from the first 3 letters of the callsign (e.g. PIA)."""
    if not callsign or len(callsign) < 4:
        return None
    prefix = callsign[:3]
    if not prefix.isalpha():
        return None
    return load_airlines().get(prefix)  # no match gives None (NULL)


def enrich_rows(rows):
    """Add airline and nearest_airport to every row."""
    for row in rows:
        row["airline"] = airline_for(row["callsign"])
        row["nearest_airport"] = nearest_airport(row["lat"], row["lon"])
    return rows
