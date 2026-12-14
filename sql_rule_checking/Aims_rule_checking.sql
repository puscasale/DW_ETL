

-- FLIGHTS

-- Check missing values in relevant Flights columns
SELECT
    COUNT(*) AS total_rows,
    COUNT(*) - COUNT(flightID) AS missing_flightid,
    COUNT(*) - COUNT(aircraftRegistration) AS missing_aircraft,
    COUNT(*) - COUNT(scheduledDeparture) AS missing_scheduleddeparture,
    COUNT(*) - COUNT(actualDeparture) AS missing_actualdeparture,
    COUNT(*) - COUNT(actualArrival) AS missing_actualarrival,
    COUNT(*) - COUNT(cancelled) AS missing_cancelled
FROM Flights;


-- Check if missing timestamps belong to cancelled flights
SELECT
    cancelled,
    COUNT(*) AS total_flights,
    COUNT(*) - COUNT(actualDeparture) AS missing_departure,
    COUNT(*) - COUNT(actualArrival) AS missing_arrival
FROM Flights
GROUP BY cancelled;


-- Identify the different delay codes and their frequency.
SELECT delayCode, COUNT(*) AS total_flights
FROM Flights
GROUP BY delayCode
ORDER BY total_flights DESC;


-- Analyze delay codes by cancellation status.
SELECT cancelled,
    COUNT(*) AS total_flights,
    COUNT(*) - COUNT(delayCode) AS null_codes,
    COUNT(*) FILTER (WHERE TRIM(delayCode) = '') AS empty_codes,
    COUNT(*) FILTER (WHERE TRIM(delayCode) <> '') AS filled_codes
FROM Flights
GROUP BY cancelled;


-- BR11: FlightID must be unique
SELECT flightID, COUNT(*) AS occurrences
FROM Flights
GROUP BY flightID
HAVING COUNT(*) > 1;


-- BR12: Check FlightID length and format
SELECT *
FROM Flights
WHERE LENGTH(flightID) <> 26
   OR flightID !~ '^[0-9]{6}-[A-Z]{3}-[A-Z]{3}-[0-9]{4}-[A-Z]{2}-[A-Z]{3}$';


-- BR12: Check date and aircraft registration consistency
SELECT
    COUNT(*) FILTER (WHERE SUBSTRING(flightID, 1, 6) <> TO_CHAR(scheduledDeparture, 'DDMMYY')) AS date_mismatch,
    COUNT(*) FILTER (WHERE SUBSTRING(flightID, 1, 6) = TO_CHAR(scheduledDeparture - INTERVAL '1 day', 'DDMMYY')) AS previous_day,
    COUNT(*) FILTER (WHERE SUBSTRING(flightID, 21, 6) <> aircraftRegistration) AS aircraft_mismatch
FROM Flights;


-- BR12: Investigate possible timezone offsets
SELECT
    COUNT(*) FILTER (
        WHERE SUBSTRING(flightID, 1, 6) =
        TO_CHAR(scheduledDeparture - INTERVAL '1 hour', 'DDMMYY')
    ) AS match_minus_1_hour,

    COUNT(*) FILTER (
        WHERE SUBSTRING(flightID, 1, 6) =
        TO_CHAR(scheduledDeparture - INTERVAL '2 hours', 'DDMMYY')
    ) AS match_minus_2_hours

FROM Flights
WHERE SUBSTRING(flightID, 1, 6) <>
      TO_CHAR(scheduledDeparture, 'DDMMYY');


-- BR12: Compare FlightID date with scheduled and actual departure
SELECT
    COUNT(*) AS total_flights,

    COUNT(*) FILTER (
        WHERE SUBSTRING(flightID, 1, 6)
        <> TO_CHAR(scheduledDeparture, 'DDMMYY')
    ) AS scheduled_date_mismatch,

    COUNT(*) FILTER (
        WHERE SUBSTRING(flightID, 1, 6)
        <> TO_CHAR(actualDeparture, 'DDMMYY')
    ) AS actual_date_mismatch

FROM Flights
WHERE cancelled = false;

-- BR12: Investigate possible timezone offsets
SELECT
    COUNT(*) AS total_flights,

    COUNT(*) FILTER (
        WHERE SUBSTRING(flightID, 1, 6) <>
        TO_CHAR(scheduledDeparture, 'DDMMYY')
    ) AS original_mismatch,

    COUNT(*) FILTER (
        WHERE SUBSTRING(flightID, 1, 6) <>
        TO_CHAR(scheduledDeparture - INTERVAL '1 hour', 'DDMMYY')
    ) AS mismatch_minus_1_hour,

    COUNT(*) FILTER (
        WHERE SUBSTRING(flightID, 1, 6) <>
        TO_CHAR(scheduledDeparture - INTERVAL '2 hours', 'DDMMYY')
    ) AS mismatch_minus_2_hours

FROM Flights;

-- BR12: Investigate daylight saving time differences
SELECT
    COUNT(*) AS total_flights,
    COUNT(*) FILTER (
        WHERE SUBSTRING(flightID, 1, 6) <>
        TO_CHAR(
            scheduledDeparture
            AT TIME ZONE 'Europe/Madrid'
            AT TIME ZONE 'UTC',
            'DDMMYY'
        )
    ) AS timezone_mismatch
FROM Flights;

-- BR14: A flight cannot last longer than 24 hours
SELECT *
FROM Flights
WHERE actualArrival - actualDeparture > INTERVAL '24 hours';


-- BR15: Identify flights departing on a different day than their scheduled departure date.
SELECT COUNT(*)
FROM Flights
WHERE cancelled = false
AND DATE(actualDeparture) <> DATE(scheduledDeparture);


-- BR17: Check departure and arrival airport consistency
SELECT
    COUNT(*) FILTER (WHERE SUBSTRING(flightID, 8, 3) IS DISTINCT FROM departureAirport) AS departure_mismatch,
    COUNT(*) FILTER (WHERE SUBSTRING(flightID, 12, 3) IS DISTINCT FROM arrivalAirport) AS arrival_mismatch
FROM Flights;



-- BR18: Actual arrival must be after actual departure
SELECT COUNT(*)
FROM Flights
WHERE actualArrival <= actualDeparture;


-- BR18: Identify the types of invalid timestamps
SELECT
    COUNT(*) FILTER (
        WHERE actualArrival = actualDeparture
    ) AS equal_timestamps,

    COUNT(*) FILTER (
        WHERE actualArrival < actualDeparture
    ) AS reversed_timestamps

FROM Flights;

-- BR18: Inspect invalid flight records
SELECT
    flightID,
    scheduledDeparture,
    scheduledArrival,
    actualDeparture,
    actualArrival,
    actualArrival - actualDeparture AS duration,
    cancelled,
    delayCode
FROM Flights
WHERE actualArrival <= actualDeparture
ORDER BY duration
LIMIT 30;

-- BR18: Investigate patterns in invalid flight timestamps
SELECT
    COUNT(*) AS invalid_flights,

    COUNT(*) FILTER (
        WHERE actualArrival = scheduledArrival
    ) AS arrival_unchanged,

    COUNT(*) FILTER (
        WHERE actualDeparture > scheduledDeparture
    ) AS late_departure,

    COUNT(*) FILTER (
        WHERE scheduledArrival > scheduledDeparture
    ) AS valid_scheduled_duration,

    COUNT(*) FILTER (
        WHERE delayCode IS NULL
        OR TRIM(delayCode) = ''
    ) AS missing_delay_code

FROM Flights
WHERE actualArrival < actualDeparture;

--SLOTS


-- Check missing values in Slots.
SELECT
    COUNT(*) AS total_slots,
    COUNT(*) - COUNT(aircraftRegistration) AS missing_aircraft,
    COUNT(*) - COUNT(scheduledDeparture) AS missing_departure,
    COUNT(*) - COUNT(scheduledArrival) AS missing_arrival,
    COUNT(*) - COUNT(kind) AS missing_kind
FROM Slots;


-- Check duplicate records in Slots.
SELECT aircraftRegistration, scheduledDeparture, scheduledArrival, kind, COUNT(*) AS occurrences
FROM Slots
GROUP BY aircraftRegistration, scheduledDeparture, scheduledArrival, kind
HAVING COUNT(*) > 1;


-- Identify the different slot types and their frequency.
SELECT kind, COUNT(*) AS total_slots
FROM Slots
GROUP BY kind;


-- BR13: Scheduled arrival must be after scheduled departure
SELECT COUNT(*)
FROM Slots
WHERE scheduledArrival <= scheduledDeparture;

-- BR13: Analyze invalid scheduled timestamps by slot type
SELECT
    kind,
    COUNT(*) AS invalid_slots,
    COUNT(*) FILTER (
        WHERE scheduledArrival = scheduledDeparture
    ) AS equal_timestamps,
    COUNT(*) FILTER (
        WHERE scheduledArrival < scheduledDeparture
    ) AS reversed_timestamps
FROM Slots
WHERE scheduledArrival <= scheduledDeparture
GROUP BY kind;

-- BR13: Inspect invalid scheduled intervals
SELECT
    aircraftRegistration,
    kind,
    scheduledDeparture,
    scheduledArrival,
    scheduledArrival - scheduledDeparture AS duration
FROM Slots
WHERE scheduledArrival <= scheduledDeparture
ORDER BY duration
LIMIT 30;

-- BR13: Compare invalid Flight slots with Flights records
SELECT
    COUNT(*) AS invalid_flight_slots,

    COUNT(*) FILTER (
        WHERE EXISTS (
            SELECT 1
            FROM Flights f
            WHERE f.aircraftRegistration = s.aircraftRegistration
              AND f.scheduledDeparture = s.scheduledDeparture
              AND f.scheduledArrival = s.scheduledArrival
        )
    ) AS identical_flights

FROM Slots s
WHERE s.kind = 'Flight'
AND s.scheduledArrival <= s.scheduledDeparture;

-- BR16: Two slots of the same aircraft cannot overlap.
SELECT COUNT(*)
FROM Slots s1
WHERE s1.scheduledArrival > s1.scheduledDeparture
AND EXISTS (
    SELECT 1
    FROM Slots s2
    WHERE s1.aircraftRegistration = s2.aircraftRegistration
      AND s2.scheduledArrival > s2.scheduledDeparture
      AND s1.ctid <> s2.ctid
      AND s1.scheduledDeparture < s2.scheduledArrival
      AND s2.scheduledDeparture < s1.scheduledArrival
);


-- Select an aircraft for overlap investigation
SELECT aircraftRegistration, COUNT(*) AS total_slots
FROM Slots
GROUP BY aircraftRegistration
ORDER BY total_slots;


-- Explore slots for a single aircraft
SELECT aircraftRegistration,
       kind,
       scheduledDeparture,
       scheduledArrival
FROM Slots
WHERE aircraftRegistration = 'XY-ZDY'
ORDER BY scheduledDeparture;


-- BR16: Investigate overlapping slots for one aircraft
SELECT
    s1.aircraftRegistration,
    s1.kind AS kind_1,
    s1.scheduledDeparture AS start_1,
    s1.scheduledArrival AS end_1,
    s2.kind AS kind_2,
    s2.scheduledDeparture AS start_2,
    s2.scheduledArrival AS end_2
FROM Slots s1
JOIN Slots s2
    ON s1.aircraftRegistration = s2.aircraftRegistration
WHERE s1.aircraftRegistration = 'XY-ZDY'
    AND s1.ctid < s2.ctid
    AND s1.scheduledArrival > s1.scheduledDeparture
    AND s2.scheduledArrival > s2.scheduledDeparture
    AND s1.scheduledDeparture < s2.scheduledArrival
    AND s2.scheduledDeparture < s1.scheduledArrival
ORDER BY s1.scheduledDeparture
LIMIT 30;


-- BR16: Count overlapping pairs by slot type
SELECT
    LEAST(s1.kind, s2.kind) AS kind_1,
    GREATEST(s1.kind, s2.kind) AS kind_2,
    COUNT(*) AS overlapping_pairs
FROM Slots s1
JOIN Slots s2
    ON s1.aircraftRegistration = s2.aircraftRegistration
WHERE s1.ctid < s2.ctid
    AND s1.scheduledArrival > s1.scheduledDeparture
    AND s2.scheduledArrival > s2.scheduledDeparture
    AND s1.scheduledDeparture < s2.scheduledArrival
    AND s2.scheduledDeparture < s1.scheduledArrival
GROUP BY 1, 2;


-- BR16: Count individual overlapping slots by type
SELECT s1.kind, COUNT(*) AS overlapping_slots
FROM Slots s1
WHERE s1.scheduledArrival > s1.scheduledDeparture
AND EXISTS (
    SELECT 1
    FROM Slots s2
    WHERE s1.aircraftRegistration = s2.aircraftRegistration
      AND s2.scheduledArrival > s2.scheduledDeparture
      AND s1.ctid <> s2.ctid
      AND s1.scheduledDeparture < s2.scheduledArrival
      AND s2.scheduledDeparture < s1.scheduledArrival
)
GROUP BY s1.kind;

-- BR16: Check whether Flight slots match Flights records
SELECT
    COUNT(*) AS total_flight_slots,

    COUNT(*) FILTER (
        WHERE EXISTS (
            SELECT 1
            FROM Flights f
            WHERE f.aircraftRegistration = s.aircraftRegistration
              AND f.scheduledDeparture = s.scheduledDeparture
              AND f.scheduledArrival = s.scheduledArrival
        )
    ) AS matching_flights

FROM Slots s
WHERE s.kind = 'Flight';


-- BR16: Investigate overlapping actual flight intervals
SELECT COUNT(*) AS overlapping_actual_pairs
FROM Flights f1
JOIN Flights f2
    ON f1.aircraftRegistration = f2.aircraftRegistration
WHERE f1.flightID < f2.flightID
    AND f1.cancelled = false
    AND f2.cancelled = false
    AND f1.actualArrival > f1.actualDeparture
    AND f2.actualArrival > f2.actualDeparture
    AND f1.actualDeparture < f2.actualArrival
    AND f2.actualDeparture < f1.actualArrival;

-- BR16: Count individual flights involved in actual overlaps
SELECT COUNT(*) AS overlapping_flights
FROM Flights f1
WHERE f1.cancelled = false
AND f1.actualArrival > f1.actualDeparture
AND EXISTS (
    SELECT 1
    FROM Flights f2
    WHERE f1.aircraftRegistration = f2.aircraftRegistration
      AND f1.flightID <> f2.flightID
      AND f2.cancelled = false
      AND f2.actualArrival > f2.actualDeparture
      AND f1.actualDeparture < f2.actualArrival
      AND f2.actualDeparture < f1.actualArrival
);
