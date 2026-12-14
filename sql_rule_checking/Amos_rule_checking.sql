SELECT * FROM attachments LIMIT 20;

SELECT * FROM forecastedorders LIMIT 20;

SELECT * from maintenanceevents  LIMIT 20;

SELECT * FROM operationinterruption  LIMIT 20;

SELECT * FROM technicallogbookorders  LIMIT 20;

SELECT * FROM workorders  LIMIT 20;

SELECT * FROM workpackages  LIMIT 20;

-- check for BR1

SELECT
    COUNT(*) AS total_rows,
    COUNT(workpackageid) AS non_null_ids,
    COUNT(DISTINCT workpackageid) AS distinct_ids,
    COUNT(*) - COUNT(workpackageid) AS null_count
FROM workpackages;

SELECT
    workpackageid,
    COUNT(*) AS occurrences
FROM workpackages
WHERE workpackageid IS NOT NULL
GROUP BY workpackageid
HAVING COUNT(*) > 1
ORDER BY occurrences DESC;

SELECT *
FROM workpackages
WHERE workpackageid IN (
    SELECT workpackageid
    FROM workpackages
    GROUP BY workpackageid
    HAVING COUNT(*) > 1
    LIMIT 5
)
ORDER BY workpackageid;

SELECT
    (SELECT COUNT(*) FROM workpackages)
    - (SELECT COUNT(*) FROM (SELECT DISTINCT * FROM workpackages) AS d) AS exact_duplicate_rows;

SELECT *
FROM workpackages
WHERE workpackageid IN (
    SELECT workpackageid
    FROM workpackages
    GROUP BY workpackageid
    HAVING COUNT(*) > 1
    LIMIT 5
)
ORDER BY workpackageid;


-- check for BR2

SELECT
    (SELECT COUNT(*) FROM workorders) AS total_rows,
    (SELECT COUNT(DISTINCT workorderid) FROM workorders) AS distinct_ids,
    (SELECT COUNT(*) FROM workorders WHERE workorderid IS NULL) AS null_count,
    (SELECT COUNT(*) FROM workorders)
        - (SELECT COUNT(*) FROM (SELECT DISTINCT * FROM workorders) AS d) AS exact_duplicate_rows;

SELECT
    workorderid,
    COUNT(*) AS cnt,
    COUNT(DISTINCT aircraftregistration) AS distinct_ac,
    COUNT(DISTINCT executiondate) AS distinct_exec_date,
    COUNT(DISTINCT kind) AS distinct_kind
FROM workorders
GROUP BY workorderid
HAVING COUNT(*) > 1
LIMIT 15;

--check for BR3

SELECT
    COUNT(*) AS total_rows,
    COUNT(maintenanceid) AS non_null_ids,
    COUNT(DISTINCT maintenanceid) AS distinct_ids,
    COUNT(*) - COUNT(maintenanceid) AS null_count
FROM maintenanceevents;

SELECT
    COUNT(*) AS total_rows,
    COUNT(maintenanceid) AS non_null_ids,
    COUNT(DISTINCT maintenanceid) AS distinct_ids,
    COUNT(*) - COUNT(maintenanceid) AS null_count
FROM operationinterruption;

SELECT
    maintenanceid,
    COUNT(*) AS cnt,
    COUNT(DISTINCT aircraftregistration) AS distinct_ac,
    COUNT(DISTINCT airport) AS distinct_airport,
    COUNT(DISTINCT starttime) AS distinct_start,
    COUNT(DISTINCT kind) AS distinct_kind
FROM maintenanceevents
GROUP BY maintenanceid
HAVING COUNT(*) > 1
LIMIT 15;

SELECT
    (SELECT COUNT(*) FROM maintenanceevents) AS total_rows,
    (SELECT COUNT(DISTINCT maintenanceid) FROM maintenanceevents) AS distinct_ids,
    (SELECT COUNT(*) FROM maintenanceevents WHERE maintenanceid IS NULL) AS null_count,
    (SELECT COUNT(*) FROM maintenanceevents)
        - (SELECT COUNT(*) FROM (SELECT DISTINCT * FROM maintenanceevents) AS d) AS exact_duplicate_rows;


-- check for BR4
SELECT
    COUNT(*) AS total_rows,
    COUNT(file) AS non_null_ids,
    COUNT(DISTINCT file) AS distinct_ids,
    COUNT(*) - COUNT(file) AS null_count
FROM attachments;


--check for BR5
SELECT column_name, data_type
FROM information_schema.columns
WHERE table_schema = 'public'
  AND table_name = 'technicallogbookorders'
ORDER BY ordinal_position;

SELECT
    reporteurclass,
    COUNT(*) AS row_count
FROM technicallogbookorders
GROUP BY reporteurclass
ORDER BY row_count DESC;

SELECT COUNT(*) FROM technicallogbookorders;

SELECT
    reporteurclass,
    COUNT(*) AS rows,
    COUNT(DISTINCT reporteurid) AS distinct_reporters,
    COUNT(*) - COUNT(DISTINCT workorderid) AS dup_workorderid_excess
FROM technicallogbookorders
GROUP BY reporteurclass;


--check for BR6

SELECT
    mel,
    COUNT(*) AS row_count
FROM technicallogbookorders
GROUP BY mel
ORDER BY row_count DESC;

SELECT
    mel,
    (due - reportingdate) AS days_diff,
    COUNT(*) AS row_count
FROM technicallogbookorders
WHERE due IS NOT NULL AND reportingdate IS NOT NULL
GROUP BY mel, (due - reportingdate)
ORDER BY mel, row_count DESC;

SELECT
    mel,
    COUNT(*) AS total_rows,
    SUM(CASE WHEN due IS NULL OR reportingdate IS NULL THEN 1 ELSE 0 END) AS null_dates,
    SUM(CASE
        WHEN (mel = 'A' AND (due - reportingdate) = 3)
          OR (mel = 'B' AND (due - reportingdate) = 10)
          OR (mel = 'C' AND (due - reportingdate) = 30)
          OR (mel = 'D' AND (due - reportingdate) = 120)
        THEN 1 ELSE 0
    END) AS exact_due_match,
    SUM(CASE
        WHEN (mel = 'A' AND (due - reportingdate) <= 3)
          OR (mel = 'B' AND (due - reportingdate) <= 10)
          OR (mel = 'C' AND (due - reportingdate) <= 30)
          OR (mel = 'D' AND (due - reportingdate) <= 120)
        THEN 1 ELSE 0
    END) AS within_due_limit,
    MIN(due - reportingdate) AS min_diff,
    MAX(due - reportingdate) AS max_diff
FROM technicallogbookorders
GROUP BY mel
ORDER BY mel;


--check for BR7
SELECT
    COUNT(*) AS total_rows,
    COUNT(airport) AS non_null_airports,
    COUNT(*) - COUNT(airport) AS null_count,
    COUNT(*) FILTER (WHERE airport IS NULL OR TRIM(airport::text) = '') AS null_or_blank_count
FROM maintenanceevents;

SELECT *
FROM maintenanceevents
WHERE airport IS NULL OR TRIM(airport::text) = ''
LIMIT 15;

--check for BR8
SELECT column_name, data_type
FROM information_schema.columns
WHERE table_schema = 'public'
  AND table_name = 'operationinterruption'
ORDER BY ordinal_position;

SELECT *
FROM operationinterruption
LIMIT 15;

WITH parsed AS (
    SELECT
        maintenanceid,
        flightid,
        departure,
        SPLIT_PART(TRIM(flightid), '-', 1) AS ddmmyy
    FROM operationinterruption
)
SELECT
    COUNT(*) AS total_rows,
    COUNT(*) FILTER (WHERE flightid IS NULL OR departure IS NULL) AS null_flight_or_dep,
    COUNT(*) FILTER (
        WHERE flightid IS NOT NULL
          AND departure IS NOT NULL
          AND (
              LENGTH(ddmmyy) <> 6
              OR ddmmyy !~ '^[0-9]{6}$'
              OR SUBSTRING(ddmmyy, 1, 2)::int <> EXTRACT(DAY FROM departure)::int
              OR SUBSTRING(ddmmyy, 3, 2)::int <> EXTRACT(MONTH FROM departure)::int
              OR SUBSTRING(ddmmyy, 5, 2)::int <> (EXTRACT(YEAR FROM departure)::int % 100)
          )
    ) AS mismatch_or_malformed_count
FROM parsed;

WITH parsed AS (
    SELECT
        maintenanceid,
        aircraftregistration,
        airport,
        kind,
        flightid,
        departure,
        delaycode,
        SPLIT_PART(TRIM(flightid), '-', 1) AS ddmmyy
    FROM operationinterruption
)
SELECT
    maintenanceid,
    flightid,
    ddmmyy,
    departure,
    aircraftregistration,
    airport,
    kind,
    delaycode
FROM parsed
WHERE flightid IS NULL
   OR departure IS NULL
   OR LENGTH(ddmmyy) <> 6
   OR ddmmyy !~ '^[0-9]{6}$'
   OR SUBSTRING(ddmmyy, 1, 2)::int <> EXTRACT(DAY FROM departure)::int
   OR SUBSTRING(ddmmyy, 3, 2)::int <> EXTRACT(MONTH FROM departure)::int
   OR SUBSTRING(ddmmyy, 5, 2)::int <> (EXTRACT(YEAR FROM departure)::int % 100)
ORDER BY maintenanceid
LIMIT 15;


--check for br10
SELECT
    column_name,
    data_type
FROM information_schema.columns
WHERE table_schema = 'public'
  AND table_name = 'maintenanceevents'
  AND column_name IN ('kind', 'duration');

SELECT
    kind,
    COUNT(*) AS total_rows,
    COUNT(duration) AS non_null_duration,
    COUNT(*) - COUNT(duration) AS null_duration,
    MIN(duration) AS min_duration,
    MAX(duration) AS max_duration
FROM maintenanceevents
GROUP BY kind
ORDER BY kind;

SELECT
    kind,
    COUNT(*) FILTER (WHERE duration < INTERVAL '0') AS negative_durations,
    COUNT(*) FILTER (WHERE duration = INTERVAL '0') AS zero_durations,
    COUNT(*) FILTER (WHERE kind = 'Revision' AND duration > INTERVAL '30 days') AS revision_over_30d,
    COUNT(*) FILTER (WHERE kind = 'Maintenance' AND duration > INTERVAL '1 day') AS maintenance_over_1d
FROM maintenanceevents
GROUP BY kind
ORDER BY kind;
