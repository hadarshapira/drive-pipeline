-- Data checks for the drive-pipeline tables.
-- Run: python scripts/athena_query.py sql/checks.sql
-- Expected for date 2026-12-16 (seed 42): 4650 valid rows, 150 quarantined.

-- 1. Row counts per partition: must match the Glue job's log
SELECT date, COUNT(*) AS valid_rows
FROM drives
GROUP BY date
ORDER BY date;

-- 2. Dedup check: every event_id appears exactly once
SELECT COUNT(*) AS total_rows, COUNT(DISTINCT event_id) AS distinct_events
FROM drives;

-- 3a. Quarantined rows per partition
SELECT date, COUNT(*) AS quarantined_rows
FROM quarantine
GROUP BY date
ORDER BY date;

-- 3b. Quarantine breakdown by reason
SELECT reject_reason, COUNT(*) AS rows
FROM quarantine
GROUP BY reject_reason
ORDER BY rows DESC;

-- 4. Business question: per-vehicle summary
SELECT vehicle_id,
       COUNT(DISTINCT session_id)  AS sessions,
       COUNT(*)                    AS frames,
       ROUND(AVG(speed_kmh), 1)    AS avg_speed_kmh,
       ROUND(MAX(speed_kmh), 1)    AS max_speed_kmh
FROM drives
WHERE date = DATE '2026-12-16'
GROUP BY vehicle_id
ORDER BY vehicle_id;

-- 5. Column pruning: one column scans far fewer bytes than SELECT *
SELECT COUNT(DISTINCT camera_id) AS cameras FROM drives;
