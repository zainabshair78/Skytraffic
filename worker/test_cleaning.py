# Test script: runs the cleaning functions on the latest saved files and
# prints the results so they can be checked by eye.

import glob
import os
import sys

# Let Python find cleaning.py in the same folder
sys.path.insert(0, os.path.dirname(__file__))
from cleaning import clean_csv, clean_opensky

# The project's main folder
base = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# Pick the last CSV file in staging (sorted by date folder, then file name)
csv_file = sorted(glob.glob(os.path.join(base, "staging", "raw", "*", "*.csv")))[-1]
rows, read, rejected = clean_csv(csv_file)
print("CSV:", read, "read,", len(rows), "kept,", rejected, "rejected")
for r in rows:
    print(r)

print()
# Do the same for the last OpenSky file
json_file = sorted(glob.glob(os.path.join(base, "staging", "raw", "*", "opensky_*.json")))[-1]
rows, read, rejected = clean_opensky(json_file)
print("OPENSKY:", read, "read,", len(rows), "kept,", rejected, "rejected")
# Show only the first 3 rows, because there can be many
for r in rows[:3]:
    print(r)
