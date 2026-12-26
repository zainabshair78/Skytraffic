import glob
import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from cleaning import clean_csv, clean_opensky

base = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

csv_file = sorted(glob.glob(os.path.join(base, "staging", "raw", "*", "*.csv")))[-1]
rows, read, rejected = clean_csv(csv_file)
print("CSV:", read, "read,", len(rows), "kept,", rejected, "rejected")
for r in rows:
    print(r)

print()
json_file = sorted(glob.glob(os.path.join(base, "staging", "raw", "*", "opensky_*.json")))[-1]
rows, read, rejected = clean_opensky(json_file)
print("OPENSKY:", read, "read,", len(rows), "kept,", rejected, "rejected")
for r in rows[:3]:
    print(r)