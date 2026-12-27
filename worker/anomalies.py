# Anomaly rules: flags sudden altitude drops, steep descents and emergency codes.

from datetime import datetime

# Special transponder codes that pilots set in an emergency
EMERGENCY_SQUAWKS = {"7500": "HIJACK", "7600": "RADIO_FAILURE", "7700": "EMERGENCY"}


def parse_time(text):
    """Turn a UTC time string into a datetime so times can be subtracted."""
    return datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ")


def check_row(row, prev=None):
    """
    row  = one clean position (after cleaning and enrichment)
    prev = the plane's last stored position (dict) or None
    Returns a list of anomalies (can be empty).
    """
    found = []
    alt = row.get("altitude_ft")
    vr = row.get("vertical_rate_fpm")

    # Helper that builds one anomaly record for this row
    def make(kind, before=None):
        return {
            "icao24": row["icao24"],
            "callsign": row.get("callsign"),
            "type": kind,
            "altitude_before_ft": before,
            "altitude_after_ft": alt,
            "detected_at": row["observed_at"],
        }

    # Rule 1: ALTITUDE_DROP (needs a previous position that is OLDER)
    if prev and alt is not None and prev.get("altitude_ft") is not None:
        t_new = parse_time(row["observed_at"])
        t_old = parse_time(prev["observed_at"])
        minutes = (t_new - t_old).total_seconds() / 60

        # Compare only positions that are at most 6 minutes apart
        if 0 < minutes <= 6:
            before = prev["altitude_ft"]
            drop = before - alt              # feet lost
            rate = drop / minutes            # feet lost per minute
            # No nearby airport was found, so this is unlikely to be a landing
            far_from_airports = row.get("nearest_airport") is None

            if before > 10000 and drop > 6000 and rate > 4000 and far_from_airports:
                found.append(make("ALTITUDE_DROP", before))

    # Rule 2: STEEP_DESCENT
    # A negative vertical rate means the plane is going down
    if vr is not None and alt is not None and vr < -6000 and alt > 10000:
        found.append(make("STEEP_DESCENT"))

    # Rule 3: emergency squawk codes
    squawk = row.get("squawk")
    if squawk in EMERGENCY_SQUAWKS:
        found.append(make("SQUAWK_" + squawk))

    return found

def mark_anomalies(rows, last_positions):
    """
    rows           = clean rows from a batch
    last_positions = dict icao24 -> previous position (read from Redis)
    Rows are checked in time order, so rows of the same plane inside one
    batch also compare with each other.
    """
    all_found = []
    prev_by_plane = dict(last_positions)   # copy, so the original is not changed

    for row in sorted(rows, key=lambda r: r["observed_at"]):
        prev = prev_by_plane.get(row["icao24"])
        found = check_row(row, prev)
        row["is_anomaly"] = bool(found)    # True if any rule matched
        all_found.extend(found)

        # this row becomes the "previous position" for the next row of the plane
        if prev is None or row["observed_at"] > prev["observed_at"]:
            prev_by_plane[row["icao24"]] = {
                "observed_at": row["observed_at"],
                "altitude_ft": row["altitude_ft"],
            }
    return all_found
