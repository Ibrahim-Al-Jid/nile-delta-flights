"""Filter rules for project 18, Flights over the Nile Delta.

The pipeline filters in NiFi before publishing, and this module is the same logic in Python, so the
expected record counts can be computed from a saved snapshot and compared with what the flow does.

The three rules, in the order they are applied:

1. The card's rule: keep only aircraft that are not on the ground (``on_ground`` is false).
2. Our rule: drop records with no barometric altitude, because an average over a window that mixes nulls
   and numbers describes a different set of aircraft than the count does.
3. Our rule: drop records with no velocity, for the same reason.
4. Our rule: drop records with an empty origin country, because a blank group says nothing.

The same rules are written in NiFi expression language in ``nifi/REBUILD.md`` and in the template. The
order only decides which reason is reported for a record that breaks several rules; the set of kept
records is the same whatever the order.
"""

IDX_ORIGIN_COUNTRY = 2
IDX_BARO_ALTITUDE = 7
IDX_ON_GROUND = 8
IDX_VELOCITY = 9

KEPT = "kept"
DROP_ON_GROUND = "on_ground"
DROP_NULL_ALTITUDE = "null_altitude"
DROP_NULL_VELOCITY = "null_velocity"
DROP_NO_COUNTRY = "no_origin_country"

REASONS = (KEPT, DROP_ON_GROUND, DROP_NULL_ALTITUDE, DROP_NULL_VELOCITY, DROP_NO_COUNTRY)


def _as_bool(value):
    """Return True, False or None for a value that may be a JSON boolean or the string NiFi holds."""
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        text = value.strip().lower()
        if text == "true":
            return True
        if text == "false":
            return False
    if isinstance(value, (int, float)):
        return bool(value)
    return None


def _is_blank(value):
    return value is None or (isinstance(value, str) and value.strip() == "")


def classify(state):
    """Return the reason a single state vector is kept or dropped."""
    if len(state) <= IDX_VELOCITY:
        return DROP_NULL_VELOCITY
    on_ground = _as_bool(state[IDX_ON_GROUND])
    if on_ground is None:
        return DROP_ON_GROUND
    if on_ground:
        return DROP_ON_GROUND
    if _is_blank(state[IDX_BARO_ALTITUDE]):
        return DROP_NULL_ALTITUDE
    if _is_blank(state[IDX_VELOCITY]):
        return DROP_NULL_VELOCITY
    if _is_blank(state[IDX_ORIGIN_COUNTRY]):
        return DROP_NO_COUNTRY
    return KEPT


def classify_snapshot(document):
    """Count the records of one OpenSky response by outcome.

    Returns a dict with one key per reason plus ``total``, ``kept`` and ``dropped``.
    """
    states = document.get("states") or []
    counts = {reason: 0 for reason in REASONS}
    for state in states:
        counts[classify(state)] += 1
    counts["total"] = len(states)
    counts["kept"] = counts[KEPT]
    counts["dropped"] = len(states) - counts[KEPT]
    return counts


def kept_records(document):
    """Return the state vectors that survive the filter, unchanged."""
    return [state for state in (document.get("states") or []) if classify(state) == KEPT]


def aggregate(document):
    """Mirror of the Spark aggregation for one snapshot.

    Per origin country: the number of aircraft, the average barometric altitude in metres and the average
    velocity in metres per second, rounded to one decimal the way the console output rounds them.
    """
    buckets = {}
    for state in kept_records(document):
        country = state[IDX_ORIGIN_COUNTRY]
        bucket = buckets.setdefault(country, {"origin_country": country, "aircraft": 0,
                                              "_altitude_sum": 0.0, "_velocity_sum": 0.0})
        bucket["aircraft"] += 1
        bucket["_altitude_sum"] += float(state[IDX_BARO_ALTITUDE])
        bucket["_velocity_sum"] += float(state[IDX_VELOCITY])
    rows = []
    for bucket in buckets.values():
        rows.append({
            "origin_country": bucket["origin_country"],
            "aircraft": bucket["aircraft"],
            "avg_altitude_m": round(bucket["_altitude_sum"] / bucket["aircraft"], 1),
            "avg_velocity_ms": round(bucket["_velocity_sum"] / bucket["aircraft"], 1),
        })
    rows.sort(key=lambda row: (-row["aircraft"], row["origin_country"]))
    return rows


def window_bounds(snapshot_time, window_seconds=300):
    """Return the start and end of the five minute window that holds the snapshot time, in UTC ISO 8601.

    Spark aligns windows to the epoch, so a snapshot at 05:35:44Z falls in the window that starts at
    05:35:00Z and ends at 05:40:00Z.
    """
    import datetime

    start = (int(snapshot_time) // window_seconds) * window_seconds
    begin = datetime.datetime.fromtimestamp(start, datetime.timezone.utc)
    end = begin + datetime.timedelta(seconds=window_seconds)
    return begin.strftime("%Y-%m-%dT%H:%M:%SZ"), end.strftime("%Y-%m-%dT%H:%M:%SZ")
