import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from anomalies import check_row

old = {"observed_at": "2026-12-06T17:02:00Z", "altitude_ft": 35000}

# 1. Real drop: 35,000 to 26,800 ft in 2 minutes, far from airports
r1 = {"icao24": "aaa111", "callsign": "PIA305", "observed_at": "2026-12-06T17:04:00Z",
      "altitude_ft": 26800, "vertical_rate_fpm": -4000, "squawk": None,
      "nearest_airport": None}
print("1 (expect ALTITUDE_DROP):", [a["type"] for a in check_row(r1, old)])

# 2. Normal landing: same drop but near an airport
r2 = dict(r1, nearest_airport="OPKC")
print("2 (expect nothing):", [a["type"] for a in check_row(r2, old)])

# 3. Emergency squawk
r3 = dict(r1, altitude_ft=35000, squawk="7700")
print("3 (expect SQUAWK_7700):", [a["type"] for a in check_row(r3, None)])

# 4. Steep descent
r4 = dict(r1, altitude_ft=20000, vertical_rate_fpm=-7000)
print("4 (expect STEEP_DESCENT):", [a["type"] for a in check_row(r4, None)])

# 5. Old position is NEWER than this row (batches finished out of order)
newer = {"observed_at": "2026-12-06T17:10:00Z", "altitude_ft": 35000}
print("5 (expect nothing):", [a["type"] for a in check_row(r1, newer)])

# 6. Normal flight
r6 = dict(r1, altitude_ft=34900, vertical_rate_fpm=0)
print("6 (expect nothing):", [a["type"] for a in check_row(r6, old)])