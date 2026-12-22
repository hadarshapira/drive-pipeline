"""
Validate raw drive records (JSON Lines) and sort them into valid and rejected.

Input:  data/raw/date=YYYY-MM-DD/*.jsonl   (written by generator/generate_drives.py)

Approach:
  1. Read every field as TEXT, so no value is lost and bad values can be
     identified one by one (a typed schema would null out the whole row).
  2. Build "typed" versions of the fields with try_cast / try_to_timestamp:
     they return null instead of failing when the text is not a valid value.
  3. Give every row a `reject_reason`: the FIRST rule it breaks, or null.
  4. Split: valid rows get their typed values; rejected rows go to quarantine
     with their original text, the reason and the time they were rejected.
  5. Drop duplicate event_ids from the valid rows.
  6. Write both as Parquet, partitioned by date.

Output: data/processed/drives/date=YYYY-MM-DD/   (valid, typed, deduplicated)
        data/quarantine/drives/date=YYYY-MM-DD/  (rejected, original text)

Run locally (inside the Glue 5 container):
    docker compose run --rm glue spark-submit jobs/validate_drives.py

In Glue, pass --raw-path / --raw-base-path / --valid-path / --quarantine-path
as job arguments. Pointing --raw-path at one date=... folder reprocesses only
that date (dynamic partition overwrite leaves the other dates untouched).
"""

import argparse
from functools import reduce

from pyspark.sql import Column, DataFrame, SparkSession, functions as F
from pyspark.sql.types import StringType, StructField, StructType


# =============================================================================
# Settings
# =============================================================================

# Default paths for local runs; in Glue they are passed as job arguments (S3 URIs)
RAW_PATH = "data/raw"                        # Spark reads every date=... folder under it
VALID_PATH = "data/processed/drives"         # output: valid, typed, deduplicated
QUARANTINE_PATH = "data/quarantine/drives"   # output: rejected rows

# Field names. Defined here (not imported from the generator) because Glue runs
# this single file; sharing code would need a wheel or zip passed with --extra-py-files.
EVENT_ID = "event_id"
SESSION_ID = "session_id"
VEHICLE_ID = "vehicle_id"
CAMERA_ID = "camera_id"
FRAME_NUMBER = "frame_number"
EVENT_TS = "event_ts"
LAT = "lat"
LON = "lon"
SPEED_KMH = "speed_kmh"
DATE = "date"

FIELDS = [EVENT_ID, SESSION_ID, VEHICLE_ID, CAMERA_ID, FRAME_NUMBER,
          EVENT_TS, LAT, LON, SPEED_KMH]

# Extra column where Spark puts lines that are not valid JSON (PERMISSIVE mode)
CORRUPT = "_corrupt_record"
REJECT_REASON = "reject_reason"
QUARANTINE_AT = "quarantine_at"

# Allowed values
CAMERAS = ["front", "rear", "left", "right"]
TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSX"   # 2026-12-16T19:29:58.000Z (X reads the "Z")


def parse_args() -> argparse.Namespace:
    """
    Input/output paths. Defaults are the local paths, so a plain local run
    needs no arguments.

    parse_known_args (not parse_args): Glue adds its own arguments to sys.argv
    (--JOB_ID, --JOB_RUN_ID, --TempDir, ...), which parse_args would reject.
    """
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    parser.add_argument("--raw-path", default=RAW_PATH,
                        help="input: the root, or a single date=... folder")
    parser.add_argument("--raw-base-path", default=RAW_PATH,
                        help="root of the date=... folders (keeps `date` when "
                             "--raw-path is a single partition)")
    parser.add_argument("--valid-path", default=VALID_PATH,
                        help="output for valid rows")
    parser.add_argument("--quarantine-path", default=QUARANTINE_PATH,
                        help="output for rejected rows")
    args, _glue_args = parser.parse_known_args()
    return args


# =============================================================================
# 1. Read
# =============================================================================

def raw_schema() -> StructType:
    """Every field as text, plus the corrupt-record column."""
    return StructType(
        [StructField(name, StringType()) for name in FIELDS]
        + [StructField(CORRUPT, StringType())]
    )


def read_raw(spark: SparkSession, path: str, base_path: str) -> DataFrame:
    """
    Read the raw JSON Lines files.

    PERMISSIVE: a line that is not valid JSON does not fail the job; it lands
    whole in CORRUPT and all other fields are null.
    The `date` column is added automatically from the date=... folder names
    (partition discovery). basePath keeps that column when `path` is one
    date=... folder (incremental run triggered for a single new file).
    cache() is required: Spark refuses to filter on CORRUPT straight from the
    file, and we also reuse this DataFrame several times.
    """
    return (
        spark.read
        .schema(raw_schema())
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", CORRUPT)
        .option("basePath", base_path)
        .json(path)
        .cache()
    )


# =============================================================================
# 2. Validation rules
# =============================================================================

def typed_fields() -> dict[str, Column]:
    """
    Typed versions of the text fields: null when the text is not a valid value.

    These are lazy expressions (instructions for Spark), not values - so they are
    combined with & | ~ and .isNull(), never with Python's and / or / not / is.
    try_cast goes through SQL (F.expr) because Column.try_cast exists only in Spark 4.
    They live inside a function because in Spark 3.5 a Column can only be built
    after the SparkSession exists (at import time it fails with AssertionError).
    """
    return {
        SPEED_KMH: F.expr(f"try_cast({SPEED_KMH} AS DOUBLE)"),
        LAT: F.expr(f"try_cast({LAT} AS DOUBLE)"),
        LON: F.expr(f"try_cast({LON} AS DOUBLE)"),
        FRAME_NUMBER: F.expr(f"try_cast({FRAME_NUMBER} AS INT)"),
        EVENT_TS: F.try_to_timestamp(F.col(EVENT_TS), F.lit(TS_FORMAT)),
    }


def any_null(names: list[str]) -> Column:
    """True if at least one of the columns is null: isNull(a) | isNull(b) | ..."""
    return reduce(lambda a, b: a | b, [F.col(name).isNull() for name in names])


def reject_reason() -> Column:
    """
    The first rule a row breaks, or null if it passes them all.

    Order matters: when() stops at the first true condition, so the most basic
    problems come first. (A broken JSON line has only nulls - checking missing
    fields first would mislabel it as missing_field.)
    """
    t = typed_fields()
    speed, lat, lon, frame, ts = (
        t[SPEED_KMH], t[LAT], t[LON], t[FRAME_NUMBER], t[EVENT_TS]
    )
    return (
        # 1. the line is not JSON at all
        F.when(F.col(CORRUPT).isNotNull(), "malformed_json")
        # 2. any field is missing. Checked explicitly for ALL fields: a comparison
        #    with null gives null, and when() treats null as "no" - so without
        #    this, a row with no camera_id or speed would pass the later rules.
        .when(any_null(FIELDS), "missing_field")
        # 3. a value is present but cannot be converted to its type ("fast")
        .when(
            (F.col(SPEED_KMH).isNotNull() & speed.isNull())
            | (F.col(LAT).isNotNull() & lat.isNull())
            | (F.col(LON).isNotNull() & lon.isNull())
            | (F.col(FRAME_NUMBER).isNotNull() & frame.isNull()),
            "wrong_type",
        )
        # 4. the time is not in ISO 8601 format
        .when(ts.isNull(), "bad_timestamp")
        # 5. a camera we don't know
        .when(~F.col(CAMERA_ID).isin(CAMERAS), "unknown_camera")
        # 6. a value outside its valid range (between() includes both ends)
        .when(
            ~speed.between(0, 250)
            | ~lat.between(-90, 90)
            | ~lon.between(-180, 180),
            "out_of_range",
        )
        .otherwise(None)
    )


# =============================================================================
# 3. Split
# =============================================================================

def split(checked: DataFrame) -> tuple[DataFrame, DataFrame]:
    """
    Return (valid, quarantine).

    valid:      rows that passed every rule, with the typed values (int, double,
                timestamp) replacing the text.
    quarantine: rejected rows, kept as the original text so they can be inspected
                and fixed later (a "dead-letter" area), plus why and when.
    """
    t = typed_fields()

    valid = (
        checked
        .filter(F.col(REJECT_REASON).isNull())
        .select(
            EVENT_ID, SESSION_ID, VEHICLE_ID, CAMERA_ID,   # text fields stay as they are
            t[FRAME_NUMBER].alias(FRAME_NUMBER),           # alias: keep the original name
            t[EVENT_TS].alias(EVENT_TS),
            t[LAT].alias(LAT),
            t[LON].alias(LON),
            t[SPEED_KMH].alias(SPEED_KMH),
            DATE,
        )
    )

    quarantine = (
        checked
        .filter(F.col(REJECT_REASON).isNotNull())
        .select(
            *FIELDS,                                       # original text, untouched
            CORRUPT,
            REJECT_REASON,
            DATE,
            F.current_timestamp().alias(QUARANTINE_AT),    # same value for the whole run
        )
    )
    return valid, quarantine


def dedup(valid: DataFrame) -> DataFrame:
    """
    Keep one row per event_id (duplicates come from at-least-once uploads).

    Causes a shuffle (rows with the same event_id must meet in one partition).
    Which copy is kept is not guaranteed - fine here because the copies are
    identical; if they could differ, use a Window + row_number with an orderBy.
    Only removes duplicates within this run, not against data written earlier.
    """
    return valid.dropDuplicates([EVENT_ID])


# =============================================================================
# 4. Write
# =============================================================================

def write_parquet(df: DataFrame, path: str) -> None:
    """
    Write df as Parquet, one folder (and one file) per date.

    repartition(DATE) puts each date in a single partition -> one file per date
    folder instead of many small files. With partitionOverwriteMode=dynamic
    (set on the session), overwrite replaces only the dates in df, so re-running
    a day is safe and other days are kept.
    """
    (
        df
        .repartition(DATE)
        .write
        .mode("overwrite")
        .partitionBy(DATE)    # date=YYYY-MM-DD/ folders; the column is not stored in the files
        .parquet(path)        # the action: this is where the job actually runs
    )


# =============================================================================
# Main
# =============================================================================

def main() -> None:
    args = parse_args()
    print("paths:", vars(args))

    spark = (
        SparkSession.builder
        .appName("validate-drives")
        # overwrite only the date partitions being written, keep the others
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")   # hide Spark's INFO/WARN noise

    raw = read_raw(spark, args.raw_path, args.raw_base_path)
    raw.printSchema()
    print("total:", raw.count())

    # Lines that are not valid JSON
    broken = raw.filter(F.col(CORRUPT).isNotNull())
    print("unparseable:", broken.count())
    broken.select(CORRUPT).show(3, truncate=60)

    # Every row with its reject reason (null = passed all rules).
    # Cached: both valid and quarantine are built from it.
    checked = raw.withColumn(REJECT_REASON, reject_reason()).cache()
    checked.groupBy(REJECT_REASON).count().orderBy("count").show()

    # Split into valid / quarantine
    valid, quarantine = split(checked)
    valid_num = valid.count()
    quarantine_num = quarantine.count()
    print("valid:", valid_num, "| quarantine:", quarantine_num)
    valid.printSchema()
    valid.show(3, truncate=False)
    quarantine.show(3, truncate=40)

    # Remove duplicates; the dropped count is a data-quality metric
    deduped = dedup(valid)
    before = valid_num
    after = deduped.count()
    dropped = before - after
    print("-- Remove duplicates --\n",
          "before:", before, "| after:", after, "| dropped:", dropped)

    # Write
    write_parquet(df=deduped, path=args.valid_path)
    write_parquet(df=quarantine, path=args.quarantine_path)

    # Read back to verify (date comes back from the folder names)
    back_deduped = spark.read.parquet(args.valid_path)
    back_deduped.printSchema()
    print("Deduped read from parquet:", back_deduped.count())
    back_quarantine = spark.read.parquet(args.quarantine_path)
    back_quarantine.printSchema()
    back_quarantine.groupBy(REJECT_REASON).count().show()

    spark.stop()


if __name__ == "__main__":
    main()
