# CSV simulator: writes a fake, deliberately messy ground-radar file into inbox/
# every minute so the workers have data to clean.

import os
import random
import time
from datetime import datetime

# The inbox folder, worked out from the location of this script
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
INBOX = os.path.join(BASE_DIR, "inbox")

# (icao24, callsign, start_lat, start_lon, alt_ft, speed_kt)
PLANES = [
    ("7609B2", "pia301 ", 31.52, 74.41, 35000, 450),   # lower-case + trailing space
    ("71D2A4", "SEP702", 33.55, 72.83, None, 310),     # missing altitude
    ("760A11", "PIA205", 24.90, 67.16, 28000, 420),
    ("896123", "UAE612", 25.50, 64.00, 38000, 480),
    ("740FFF", "ABQ118", 30.20, 71.40, 12000, 350),
]


def make_file():
    """Create one CSV file containing a row for each plane."""
    now = datetime.now()  # CSV times are in PKT
    stamp = now.strftime("%Y-%m-%dT%H:%M:%S")
    lines = ["icao24,callsign,time,lat,lon,alt_ft,speed_kt"]   # header row

    for icao, call, lat, lon, alt, spd in PLANES:
        # Shift the position slightly around the starting point
        lat += random.uniform(-0.05, 0.05)
        lon += random.uniform(-0.05, 0.05)
        # Leave the field empty if the altitude is missing
        alt_text = "" if alt is None else str(alt)
        row = f"{icao},{call},{stamp},{lat:.2f},{lon:.2f},{alt_text},{spd}"
        lines.append(row)
        # repeat the first plane's row on purpose (duplicate)
        if icao == "7609B2":
            lines.append(row)

    # The file name includes the hour and minute
    name = f"simulated_radar_{now.strftime('%H%M')}.csv"
    path = os.path.join(INBOX, name)
    with open(path, "w") as f:
        f.write("\n".join(lines) + "\n")
    print("Wrote", path)


if __name__ == "__main__":
    os.makedirs(INBOX, exist_ok=True)   # create the inbox if it is missing
    # Keep running and write a new file every 60 seconds
    while True:
        make_file()
        time.sleep(60)
