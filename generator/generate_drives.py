"""
Synthetic drive-data generator (JSON Lines) with deliberate data-quality issues.

Story: vehicles go on drives ("sessions"). Each vehicle has 4 cameras, and every
second each camera captures one frame. Every frame becomes one JSON record:

    {"event_id": "...", "session_id": "S-000001", "vehicle_id": "V-017",
     "camera_id": "front", "frame_number": 12, "event_ts": "2026-12-16T08:31:02.000Z",
     "lat": 32.0853, "lon": 34.7818, "speed_kmh": 63.4}

To give the Spark job (stage 3) something to validate, about 3% of the records are
corrupted on purpose (6 issue types) and about 2% of the clean ones are duplicated.
The run prints a summary of how many records of each kind it wrote: that is the
"ground truth" the validation must reproduce.

Everything random goes through one seeded random.Random, including the event ids,
so the same --seed and --date always produce exactly the same file.

Output layout (Hive-style partitioning, understood by Spark and Athena):
    data/raw/date=YYYY-MM-DD/drives_NNN.jsonl

Usage:
    python generator/generate_drives.py --seed 42 --date 2026-12-16
    python generator/generate_drives.py --sessions 20 --seconds 60 --batch 2
    python generator/generate_drives.py --help
"""

import argparse
import json
import math
import random
import uuid
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path


# =============================================================================
# Settings
# =============================================================================

BAD_RATE = 0.03   # share of records that get corrupted
DUP_RATE = 0.02   # share of clean records that get an exact duplicate

# Field names, defined once. A typo in a constant fails loudly (NameError);
# a typo in a string key silently creates a wrong field. Stage 3 can import these.
EVENT_ID = "event_id"
SESSION_ID = "session_id"
VEHICLE_ID = "vehicle_id"
CAMERA_ID = "camera_id"
FRAME_NUMBER = "frame_number"
EVENT_TS = "event_ts"
LAT = "lat"
LON = "lon"
SPEED_KMH = "speed_kmh"

FIELDS = [EVENT_ID, SESSION_ID, VEHICLE_ID, CAMERA_ID, FRAME_NUMBER,
          EVENT_TS, LAT, LON, SPEED_KMH]

CAMERAS = ["front", "rear", "left", "right"]

# Starting points (lat, lon) for drives
CITIES = {
    "Tel Aviv": (32.0853, 34.7818),
    "Jerusalem": (31.7683, 35.2137),
    "Haifa": (32.7940, 34.9896),
    "Beer Sheva": (31.2520, 34.7915),
}

# The data-quality problems we inject. Duplicates are handled separately.
ISSUES = ["missing_field", "out_of_range", "wrong_type",
          "bad_timestamp", "unknown_camera", "truncated"]


# =============================================================================
# 1. One clean record
# =============================================================================

def make_uuid7(ts: datetime, rng: random.Random) -> uuid.UUID:
    """
    Build a UUIDv7 from the event time and the seeded RNG.

    uuid.uuid7() uses the current clock and OS randomness, so it ignores our seed.
    Building it by hand keeps the ids reproducible, and puts the *event* time in
    the id (so sorting ids sorts events).

    UUIDv7 layout, 128 bits, left to right:
        48 bits time in ms | 4 bits version (7) | 12 bits random
        | 2 bits variant (10) | 62 bits random
    Each part is shifted left by the number of bits to its right, then OR-ed in.
    """
    ms = int(ts.timestamp() * 1000)
    value = (
        (ms << 80)                       # time:    80 = 4 + 12 + 2 + 62 bits to its right
        | (7 << 76)                      # version: 76 = 12 + 2 + 62
        | (rng.getrandbits(12) << 64)    # rand_a:  64 = 2 + 62
        | (0b10 << 62)                   # variant: 62
        | rng.getrandbits(62)            # rand_b:  rightmost, no shift
    )
    return uuid.UUID(int=value)


def make_record(session_id, vehicle_id, camera_id, frame_number,
                ts: datetime, lat, lon, speed_kmh, rng: random.Random | None = None) -> dict:
    """Return one clean frame record as a dict."""
    # With an rng the id is reproducible; without one (quick tests) fall back to uuid7().
    event_id = make_uuid7(ts, rng) if rng is not None else uuid.uuid7()
    return {
        EVENT_ID: str(event_id),
        SESSION_ID: session_id,
        VEHICLE_ID: vehicle_id,
        CAMERA_ID: camera_id,
        FRAME_NUMBER: frame_number,
        # ISO 8601 in UTC, ending with "Z" (same meaning as "+00:00")
        EVENT_TS: ts.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        LAT: round(lat, 6),              # 6 decimals ~ 10 cm
        LON: round(lon, 6),
        SPEED_KMH: round(speed_kmh, 1),
    }


# =============================================================================
# 2. One drive session
# =============================================================================

def make_session(session_no: int, day: datetime, seconds: int,
                 rng: random.Random) -> list[dict]:
    """
    Return all clean records of one drive: `seconds` seconds x 4 cameras.

    The car moves like a real car: speed and heading change a little every second
    (a "random walk"), so consecutive records are close to each other.
    """
    session_id = f"S-{session_no:06d}"                         # 7 -> "S-000007"
    vehicle_id = f"V-{rng.randint(1, 20):03d}"                 # V-001 .. V-020
    lat, lon = rng.choice(list(CITIES.values()))
    start = day + timedelta(seconds=rng.randint(6 * 3600, 20 * 3600))  # 06:00-20:00 UTC
    heading = rng.uniform(0, 2 * math.pi)    # radians: 0 = north, pi/2 = east
    speed = rng.uniform(20, 60)              # km/h

    records = []
    for second in range(seconds):
        # Speed: small random change, then clamp into [0, 130].
        # The clamp guarantees the generator never creates an invalid speed by
        # accident - invalid values come only from corrupt().
        speed = min(130, max(0, speed + rng.uniform(-3, 3)))
        heading += rng.uniform(-0.1, 0.1)

        # Move: split the distance into a north part (cos) and an east part (sin),
        # then convert km to degrees. 1 degree of latitude ~ 111 km everywhere;
        # 1 degree of longitude shrinks towards the poles: 111 * cos(latitude).
        distance_km = speed / 3600
        lat += distance_km * math.cos(heading) / 111
        lon += distance_km * math.sin(heading) / (111 * math.cos(math.radians(lat)))

        ts = start + timedelta(seconds=second)
        for camera_id in CAMERAS:            # every camera captures one frame per second
            records.append(make_record(
                session_id=session_id,
                vehicle_id=vehicle_id,
                camera_id=camera_id,
                frame_number=second,
                ts=ts,
                lat=lat,
                lon=lon,
                speed_kmh=speed,
                rng=rng,
            ))
    return records


# =============================================================================
# 3. Breaking records on purpose
# =============================================================================

def corrupt(rec: dict, rng: random.Random) -> tuple[str, str]:
    """
    Break one clean record in one random way.

    Returns (line, issue_name). It returns text, not a dict, because a truncated
    line is no longer valid JSON and cannot be a dict.
    """
    bad = dict(rec)   # a copy: `bad = rec` would be the same dict and break the original too
    issue = rng.choice(ISSUES)

    if issue == "missing_field":         # a bug in the sending system
        bad[rng.choice([SESSION_ID, VEHICLE_ID])] = None          # -> null in JSON
    elif issue == "out_of_range":        # a faulty sensor (valid range is 0-250)
        bad[SPEED_KMH] = (round(rng.uniform(-250, -1), 1) if rng.random() < 0.5
                          else round(rng.uniform(251, 500), 1))
    elif issue == "wrong_type":          # a schema change upstream
        bad[SPEED_KMH] = "fast"
    elif issue == "bad_timestamp":       # another system's date format
        bad[EVENT_TS] = "16/12/2026 19:29:58"
    elif issue == "unknown_camera":      # a new car model the pipeline doesn't know yet
        bad[CAMERA_ID] = "roof"

    line = json.dumps(bad)               # dict -> JSON text (None becomes null here)
    if issue == "truncated":             # a file cut in the middle of an upload
        # Cut somewhere in the middle. The closing "}" is always lost, so the
        # line is guaranteed to be invalid JSON.
        line = line[:rng.randint(10, len(line) - 10)]

    return line, issue


# =============================================================================
# 4. Putting it together and writing the file
# =============================================================================

def build_lines(sessions: int, seconds: int, day: datetime,
                rng: random.Random) -> list[tuple[str, str]]:
    """
    Return every line of the file as (line, kind).

    kind is "clean", an issue name, or "duplicate". Only the text goes into the
    file; the kinds are kept for the summary (the ground truth for stage 3).
    """
    lines = []
    for session_no in range(1, sessions + 1):
        for rec in make_session(session_no, day, seconds, rng):
            if rng.random() < BAD_RATE:
                lines.append(corrupt(rec, rng))              # already a (line, issue) pair
            else:
                lines.append((json.dumps(rec), "clean"))

    # Duplicates: exact copies of clean lines (like a retry after a network error),
    # inserted at random positions anywhere in the file.
    clean = [line for line, kind in lines if kind == "clean"]
    n_dups = int(len(clean) * DUP_RATE)
    for line in rng.sample(clean, n_dups):                   # sample = no line picked twice
        pos = rng.randint(0, len(lines))                     # len(lines) = append at the end
        lines.insert(pos, (line, "duplicate"))
    return lines


def write_jsonl(lines: list[tuple[str, str]], out_dir: str, day: datetime,
                batch: int = 1) -> Path:
    """
    Write the lines as JSON Lines to out_dir/date=YYYY-MM-DD/drives_NNN.jsonl.

    The "date=..." folder is Hive-style partitioning: Spark and Athena read it as
    a `date` column and can skip the folders of other days.
    """
    folder = Path(out_dir) / f"date={day.strftime('%Y-%m-%d')}"
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"drives_{batch:03d}.jsonl"              # batch 1 -> drives_001.jsonl
    # newline="\n": Unix line endings even on Windows (the file will be read on Linux)
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        for line, _kind in lines:                            # _kind: unpacked but not used
            f.write(line + "\n")                             # one record per line, no indent
    return path


# =============================================================================
# 5. Command line
# =============================================================================

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Generate synthetic drive data (JSON Lines).")
    p.add_argument("--sessions", type=int, default=10, help="number of drive sessions (default 10)")
    p.add_argument("--seconds", type=int, default=120, help="length of each session in seconds (default 120)")
    p.add_argument("--date", default=datetime.now(timezone.utc).strftime("%Y-%m-%d"),
                   help="day of the drives, YYYY-MM-DD (default: today, UTC)")
    p.add_argument("--seed", type=int, default=None, help="random seed (default: random, printed at the end)")
    p.add_argument("--out", default="data/raw", help="output root folder (default data/raw)")
    p.add_argument("--batch", type=int, default=1, help="batch number for the file name (default 1)")
    return p.parse_args()


def print_summary(lines: list[tuple[str, str]]) -> None:
    """Print how many lines of each kind were written, with percentages."""
    counts = Counter(kind for _line, kind in lines)
    total = len(lines)
    for kind, n in counts.most_common():
        print(f"{kind:15} {n:6} {n / total:7.1%}")
    print(f"{'total':15} {total:6}")


def main() -> None:
    args = parse_args()

    # No --seed: pick one at random, and print it so this exact run can be repeated.
    seed = args.seed if args.seed is not None else random.randrange(1_000_000)
    rng = random.Random(seed)

    # "2026-12-16" -> midnight of that day. strptime gives a time without a time
    # zone, so we attach UTC explicitly.
    day = datetime.strptime(args.date, "%Y-%m-%d").replace(tzinfo=timezone.utc)

    lines = build_lines(args.sessions, args.seconds, day, rng)
    path = write_jsonl(lines, args.out, day, args.batch)
    print(f"seed={seed}  wrote {len(lines)} lines to {path}")
    print_summary(lines)


# Runs only when the file is executed directly, not when it is imported
# (stage 3 will import the field-name constants from here).
if __name__ == "__main__":
    main()
