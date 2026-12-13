import os
import logging
import polars as pl
import pendulum
from datetime import timedelta
from bisect import bisect_left, bisect_right
from airflow.sdk import dag, task, get_current_context
from contextlib import closing


STAGING_AREA_PATH = os.environ.get("STAGING_AREA_PATH", "./staging_area")
REJECTED_RECORDS_PATH = os.environ.get("REJECTED_RECORDS_PATH", "./rejected_records")

FLIGHT_MEASURES = [
    "flightHours",
    "flightCycles",
    "delays",
    "delayedMinutes",
    "cancellations"
]


# Auxiliary functions

def load_df(data_path: str, schema_overrides=None) -> pl.DataFrame:
    return pl.read_csv(
        data_path,
        infer_schema_length=None,
        schema_overrides=schema_overrides
    )


def load_df_lazy(data_path: str, schema_overrides=None) -> pl.LazyFrame:
    return pl.scan_csv(
        data_path,
        infer_schema_length=None,
        schema_overrides=schema_overrides
    )


def atomic_write_csv(df: pl.DataFrame, path: str):
    # Write to a temporary file before replacing the checkpoint
    temp_path = f"{path}.tmp"

    try:
        df.write_csv(temp_path)
        os.replace(temp_path, path)

    except Exception:
        if os.path.exists(temp_path):
            os.remove(temp_path)

        logging.exception("Could not write CSV %s", path)
        raise


def write_df(df: pl.DataFrame, index=0) -> str:
    context = get_current_context()

    task_id = context["task"].task_id
    dag_id = context["dag"].dag_id
    run_id = context["run_id"]

    run_path = os.path.join(
        STAGING_AREA_PATH,
        dag_id,
        run_id
    )

    os.makedirs(run_path, exist_ok=True)

    path = os.path.join(
        run_path,
        f"{task_id}_{index}.csv"
    )

    atomic_write_csv(df, path)

    logging.info("Checkpoint saved %s", path)

    return path


def save_rejected(df: pl.DataFrame, filename: str):
    context = get_current_context()

    dag_id = context["dag"].dag_id
    run_id = context["run_id"]

    run_path = os.path.join(
        REJECTED_RECORDS_PATH,
        dag_id,
        run_id
    )

    path = os.path.join(run_path, filename)

    if df.height > 0:
        os.makedirs(run_path, exist_ok=True)
        atomic_write_csv(df, path)

        logging.info(
            "Audit file %s saved with %s records",
            filename, df.height
        )

    # Remove old audit files if a retry finds no invalid records
    elif os.path.exists(path):
        os.remove(path)
        logging.info("Old audit file removed %s", filename)


def extract_aims(table: str) -> str:
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    hook = PostgresHook(postgres_conn_id="AIMS")

    
    with closing(hook.get_conn()) as conn:
        df = pl.read_database(
            query=f"SELECT * FROM public.{table}",
            connection=conn,
            infer_schema_length=None
        )

    logging.info("%s extracted %s records", table, df.height)

    return write_df(df)


@dag(
    dag_id="ACME_AIMS_ETL",
    schedule=None,
    tags=["ETL"],
    doc_md="ETL workflow for AircraftUtilization",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=30)
    }
)
def etl_dag():

    # Extraction

    @task(doc_md="Load Flights from AIMS")
    def load_AIMS_flights():
        return extract_aims("Flights")

    @task(doc_md="Load Slots from AIMS")
    def load_AIMS_slots():
        return extract_aims("Slots")


    # Data cleaning and validation

    @task(doc_md="BR11 and BR12 Validate flight identifiers")
    def validate_flight_identifiers(data_path: str):

        # Keep leading zeros in delay codes
        df = load_df(data_path, schema_overrides={"delaycode": pl.String})

        # BR11 Validate FlightID uniqueness

        duplicates = df.filter(
            ~pl.struct(df.columns).is_first_distinct()
        )

        df_unique = df.unique(maintain_order=True)

        invalid_mask = (
            pl.col("flightid").is_null()
            | (pl.col("flightid").str.strip_chars() == "")
            | pl.col("flightid").is_duplicated()
        ).fill_null(True)

        invalid_df = df_unique.filter(invalid_mask)
        clean_df = df_unique.filter(~invalid_mask)

        save_rejected(duplicates, "br11_identical_duplicates.csv")
        save_rejected(invalid_df, "br11_invalid_flight_ids.csv")

        logging.info(
            "BR11 duplicates %s invalid IDs %s valid flights %s",
            duplicates.height, invalid_df.height, clean_df.height
        )

        # BR12 Validate FlightID format and consistency

        df = clean_df

        pattern = r"^[0-9]{6}-[A-Z]{3}-[A-Z]{3}-[0-9]{4}-[A-Z]{2}-[A-Z]{3}$"

        scheduled = pl.col("scheduleddeparture").str.to_datetime(
            strict=False
        )

        # Convert the date to UTC only for FlightID validation
        df_checked = df.with_columns(
            pl.col("flightid").str.contains(pattern)
            .fill_null(False).alias("valid_format"),

            pl.col("flightid").str.slice(0, 6)
            .alias("encoded_date"),

            pl.col("flightid").str.slice(-6, 6)
            .alias("encoded_aircraft"),

            scheduled.dt.strftime("%d%m%y")
            .alias("scheduled_date"),

            scheduled.dt.replace_time_zone(
                "Europe/Madrid",
                ambiguous="latest",
                non_existent="null"
            ).dt.convert_time_zone("UTC")
            .dt.strftime("%d%m%y").alias("utc_date")
        )

        df_checked = df_checked.with_columns(
            (
                pl.col("encoded_aircraft")
                == pl.col("aircraftregistration")
            ).fill_null(False).alias("valid_aircraft")
        )

        original_mismatch = (
            pl.col("encoded_date") != pl.col("scheduled_date")
        ).fill_null(True)

        utc_mismatch = (
            pl.col("encoded_date") != pl.col("utc_date")
        ).fill_null(True)

        invalid_mask = (
            ~pl.col("valid_format")
            | ~pl.col("valid_aircraft")
            | utc_mismatch
        )

        invalid_df = df_checked.filter(invalid_mask)

        # Keep the original timestamps and columns
        clean_df = df_checked.filter(
            ~invalid_mask
        ).select(df.columns)

        save_rejected(invalid_df, "br12_invalid_flight_ids.csv")

        logging.info(
            "BR12 date mismatches before UTC %s after UTC %s invalid IDs %s",
            df_checked.filter(original_mismatch).height,
            df_checked.filter(utc_mismatch).height,
            invalid_df.height
        )

        return write_df(clean_df)


    @task(doc_md="BR13 Validate scheduled slot durations")
    def clean_BR13(data_path: str):

        df = load_df(data_path)

        departure = pl.col("scheduleddeparture").str.to_datetime(strict=False)
        arrival = pl.col("scheduledarrival").str.to_datetime(strict=False)

        valid_mask = (arrival > departure).fill_null(False)

        invalid_df = df.filter(~valid_mask)
        clean_df = df.filter(valid_mask)

        save_rejected(invalid_df, "br13_invalid_slots.csv")

        logging.info(
            "BR13 invalid slots %s valid slots %s",
            invalid_df.height, clean_df.height
        )

        return write_df(clean_df)


    @task(doc_md="BR16 Resolve overlapping flight slots")
    def clean_BR16(data_path: str, flights_path: str):

            df = load_df(data_path)

            flights_df = load_df(
                flights_path,
                schema_overrides={"delaycode": pl.String}
            )

            # Validate slot types
            invalid_slots = df.filter(
                ~pl.col("kind")
                .is_in(["Flight", "Maintenance"])
                .fill_null(False)
            )

            save_rejected(invalid_slots, "invalid_slot_types.csv")

            if invalid_slots.height > 0:
                raise ValueError("Unexpected slot type")

            # Parse slot timestamps
            df = df.with_columns(
                pl.col("scheduleddeparture").str.to_datetime(
                    time_unit="us"
                ),
                pl.col("scheduledarrival").str.to_datetime(
                    time_unit="us"
                )
            )

            keys = [
                "aircraftregistration",
                "scheduleddeparture",
                "scheduledarrival"
            ]

            flight_slots = df.filter(
                pl.col("kind") == "Flight"
            ).with_row_index("slot_id")

            maintenance_slots = df.filter(
                pl.col("kind") == "Maintenance"
            )

            # Prepare flight reference
            flight_reference = flights_df.select(
                "flightid",
                "aircraftregistration",

                pl.col("scheduleddeparture").str.to_datetime(
                    time_unit="us"
                ),

                pl.col("scheduledarrival").str.to_datetime(
                    time_unit="us"
                ),

                "cancelled",
                "valid_for_flight_hours"
            )

            # Check that each slot has a unique flight reference
            ambiguous_references = flight_reference.filter(
                pl.struct(keys).is_duplicated()
            )

            save_rejected(
                ambiguous_references,
                "br16_ambiguous_flight_references.csv"
            )

            unique_reference = flight_reference.filter(
                ~pl.struct(keys).is_duplicated()
            )

            # Associate slots with their corresponding flights
            flight_slots = flight_slots.join(
                unique_reference,
                on=keys,
                how="left",
                validate="m:1"
            )

            unmatched_slots = flight_slots.filter(
                pl.col("flightid").is_null()
            )

            save_rejected(
                unmatched_slots,
                "br16_unmatched_flight_slots.csv"
            )

            matched_slots = flight_slots.filter(
                pl.col("flightid").is_not_null()
            )

            # Assign priority according to flight data quality
            matched_slots = matched_slots.with_columns(

                pl.when(
                    ~pl.col("cancelled")
                    & pl.col("valid_for_flight_hours")
                )
                .then(0)

                .when(~pl.col("cancelled"))
                .then(1)

                .otherwise(2)

                .alias("priority")
            )

            accepted_slots = []
            rejected_slots = []
            original_overlap_pairs = 0

            # Resolve flight overlaps separately for each aircraft
            for aircraft_df in matched_slots.partition_by(
                "aircraftregistration"
            ):

                rows = aircraft_df.sort([
                    "priority",
                    "scheduledarrival",
                    "scheduleddeparture",
                    "flightid",
                    "slot_id"
                ]).to_dicts()

                starts = sorted(
                    row["scheduleddeparture"] for row in rows
                )

                ends = sorted(
                    row["scheduledarrival"] for row in rows
                )

                # Count original overlapping pairs
                for row in rows:

                    original_overlap_pairs += (
                        bisect_left(
                            starts,
                            row["scheduledarrival"]
                        )
                        - bisect_right(
                            ends,
                            row["scheduleddeparture"]
                        )
                        - 1
                    )

                selected = []
                selected_starts = []

                # Keep higher priority slots without overlaps
                for row in rows:

                    start = row["scheduleddeparture"]
                    end = row["scheduledarrival"]

                    position = bisect_left(
                        selected_starts, start
                    )

                    conflict = None

                    # Check the previous accepted interval
                    if position > 0:

                        previous = selected[position - 1]

                        if previous["scheduledarrival"] > start:
                            conflict = previous

                    # Check the next accepted interval
                    if conflict is None and position < len(selected):

                        following = selected[position]

                        if following["scheduleddeparture"] < end:
                            conflict = following

                    if conflict is not None:

                        rejected_slots.append({
                            **row,
                            "conflicting_flightid": conflict["flightid"],
                            "conflicting_slot_id": conflict["slot_id"],
                            "conflicting_priority": conflict["priority"],
                            "rejection_reason": "Overlapping flight slot"
                        })

                    else:

                        selected.insert(position, row)
                        selected_starts.insert(position, start)

                accepted_slots.extend(selected)

            original_overlap_pairs //= 2

            accepted_df = pl.DataFrame(
                accepted_slots,
                schema=matched_slots.schema
            )

            rejected_df = pl.DataFrame(
                rejected_slots,
                schema={
                    **matched_slots.schema,
                    "conflicting_flightid": pl.String,
                    "conflicting_slot_id": pl.UInt32,
                    "conflicting_priority": pl.Int32,
                    "rejection_reason": pl.String
                }
            )

            save_rejected(
                rejected_df,
                "br16_rejected_flight_slots.csv"
            )

            # Verify that all original flight slots are accounted for
            if flight_slots.height != (
                accepted_df.height
                + rejected_df.height
                + unmatched_slots.height
            ):
                raise ValueError("BR16 Flight slot count mismatch")

            # Verify that accepted flight slots do not overlap
            remaining_overlaps = 0

            for aircraft_df in accepted_df.partition_by(
                "aircraftregistration"
            ):

                rows = aircraft_df.sort([
                    "scheduleddeparture",
                    "scheduledarrival"
                ]).to_dicts()

                starts = sorted(
                    row["scheduleddeparture"] for row in rows
                )

                ends = sorted(
                    row["scheduledarrival"] for row in rows
                )

                for row in rows:

                    remaining_overlaps += (
                        bisect_left(
                            starts,
                            row["scheduledarrival"]
                        )
                        - bisect_right(
                            ends,
                            row["scheduleddeparture"]
                        )
                        - 1
                    )

            remaining_overlaps //= 2

            if remaining_overlaps > 0:
                raise ValueError("BR16 Unresolved flight overlaps")

            # Merge maintenance intervals to prevent double counting
            merged_maintenance = []

            for aircraft_df in maintenance_slots.partition_by(
                "aircraftregistration"
            ):

                rows = aircraft_df.sort(
                    "scheduleddeparture"
                ).to_dicts()

                aircraft_id = rows[0]["aircraftregistration"]

                current_start = rows[0]["scheduleddeparture"]
                current_end = rows[0]["scheduledarrival"]

                for row in rows[1:]:

                    start = row["scheduleddeparture"]
                    end = row["scheduledarrival"]

                    if start <= current_end:

                        current_end = max(current_end, end)

                    else:

                        merged_maintenance.append({
                            "aircraftregistration": aircraft_id,
                            "scheduleddeparture": current_start,
                            "scheduledarrival": current_end
                        })

                        current_start = start
                        current_end = end

                merged_maintenance.append({
                    "aircraftregistration": aircraft_id,
                    "scheduleddeparture": current_start,
                    "scheduledarrival": current_end
                })

            merged_df = pl.DataFrame(
                merged_maintenance,
                schema={
                    "aircraftregistration": pl.String,
                    "scheduleddeparture": pl.Datetime("us"),
                    "scheduledarrival": pl.Datetime("us")
                }
            ).with_columns(
                (
                    (
                        pl.col("scheduledarrival")
                        - pl.col("scheduleddeparture")
                    ).dt.total_microseconds()
                    / 3_600_000_000
                ).alias("maintenance_hours")
            )

            # Log BR16 results
            logging.info(
                "BR16 original flight slots %s",
                flight_slots.height
            )

            logging.info(
                "BR16 original overlapping flight pairs %s",
                original_overlap_pairs
            )

            logging.info(
                "BR16 unmatched flight slots %s",
                unmatched_slots.height
            )

            logging.info(
                "BR16 accepted flight slots %s",
                accepted_df.height
            )

            logging.info(
                "BR16 rejected overlapping flight slots %s",
                rejected_df.height
            )

            logging.info(
                "BR16 remaining scheduled flight overlaps %s",
                remaining_overlaps
            )

            logging.info(
                "BR16 merged maintenance intervals %s",
                merged_df.height
            )

            # Save cleaned flight slots separately
            write_df(
                accepted_df.sort([
                    "aircraftregistration",
                    "scheduleddeparture"
                ]),
                index=1
            )

            # Preserve the original maintenance output
            return write_df(merged_df)


    @task(doc_md="BR14 BR15 BR17 and BR18 Validate flight data")
    def validate_flight_data(data_path: str):

        df = load_df(data_path, schema_overrides={"delaycode": pl.String})

        # Every flight must have a cancellation status
        invalid_cancelled = df.filter(
            pl.col("cancelled").is_null()
        )

        save_rejected(invalid_cancelled, "invalid_cancelled_status.csv")

        if invalid_cancelled.height > 0:
            raise ValueError("Missing cancellation status")

        departure = pl.col("actualdeparture").str.to_datetime(strict=False)
        arrival = pl.col("actualarrival").str.to_datetime(strict=False)

        non_cancelled = (~pl.col("cancelled")).fill_null(False)

        # BR14 Validate maximum flight duration

        invalid_mask = (
            non_cancelled
            & ((arrival - departure) > pl.duration(hours=24))
        ).fill_null(False)

        invalid_df = df.filter(invalid_mask)

        save_rejected(invalid_df, "br14_invalid_duration.csv")

        df = df.with_columns(
            (~invalid_mask).alias("br14_valid")
        )

        logging.info(
            "BR14 flights exceeding 24 hours %s",
            invalid_df.height
        )

        # BR15 Assign flights to the scheduled departure date

        df = df.with_columns(
            pl.col("scheduleddeparture")
            .str.to_datetime(strict=False)
            .dt.date().alias("timeID")
        )

        different_dates = df.filter(
            non_cancelled
            & (departure.dt.date() != pl.col("timeID"))
        )

        missing_dates = df.filter(
            pl.col("timeID").is_null()
        )

        save_rejected(missing_dates, "br15_missing_time_ids.csv")

        if missing_dates.height > 0:
            raise ValueError("BR15 Missing scheduled departure dates")

        logging.info(
            "BR15 different departure dates %s",
            different_dates.height
        )

        # BR17 Validate departure and arrival airports

        df_checked = df.with_columns(
            pl.col("flightid").str.slice(7, 3)
            .alias("encoded_departure_airport"),

            pl.col("flightid").str.slice(11, 3)
            .alias("encoded_arrival_airport")
        )

        valid_airports = (
            (
                pl.col("encoded_departure_airport")
                == pl.col("departureairport")
            )
            & (
                pl.col("encoded_arrival_airport")
                == pl.col("arrivalairport")
            )
        ).fill_null(False)

        invalid_df = df_checked.filter(~valid_airports)

        save_rejected(
            invalid_df,
            "br17_airport_mismatches.csv"
        )

        # Keep airport mismatches because they may be diverted flights
        df = df_checked.with_columns(
            valid_airports.alias("br17_valid")
        ).select(df.columns + ["br17_valid"])

        logging.info(
            "BR17 airport mismatches %s",
            invalid_df.height
        )

        # BR18 Validate actual flight durations

        valid_duration = (
            arrival > departure
        ).fill_null(False)

        invalid_df = df.filter(
            non_cancelled & ~valid_duration
        )

        save_rejected(
            invalid_df,
            "br18_invalid_flight_times.csv"
        )

        # Invalid durations are excluded only from FlightHours
        clean_df = df.with_columns(
            valid_duration.alias("br18_valid"),

            (
                non_cancelled
                & valid_duration
                & pl.col("br14_valid").fill_null(False)
            ).alias("valid_for_flight_hours")
        )

        logging.info(
            "BR18 invalid durations %s valid flights for FlightHours %s",
            invalid_df.height,
            clean_df.filter(pl.col("valid_for_flight_hours")).height
        )

        return write_df(clean_df)
    
    @task(doc_md="Resolve overlapping actual flights")
    def resolve_actual_flight_overlaps(
        flights_path: str,
        maintenance_path: str
    ):

        df = load_df(
            flights_path,
            schema_overrides={"delaycode": pl.String}
        )

        # Load accepted scheduled flight slots
        slots_path = os.path.join(
            os.path.dirname(maintenance_path),
            "clean_BR16_1.csv"
        )

        accepted_slots = load_df(slots_path)

        accepted_ids = set(
            accepted_slots["flightid"].to_list()
        )

        # Select flights with valid actual durations
        valid_flights = df.filter(
            pl.col("valid_for_flight_hours")
        ).with_columns(
            pl.col("actualdeparture").str.to_datetime(),
            pl.col("actualarrival").str.to_datetime(),

            pl.col("scheduleddeparture")
            .str.to_datetime(strict=False),

            pl.col("scheduledarrival")
            .str.to_datetime(strict=False)
        )

        rejected_flights = []
        rejected_ids = set()
        overlapping_flights = []
        original_overlap_pairs = 0

        # Resolve overlaps separately for each aircraft
        for aircraft_df in valid_flights.partition_by(
            "aircraftregistration"
        ):

            rows = aircraft_df.to_dicts()

            starts = sorted(
                row["actualdeparture"] for row in rows
            )

            ends = sorted(
                row["actualarrival"] for row in rows
            )

            # Count original overlaps and preserve affected flights
            for row in rows:

                overlap_count = (
                    bisect_left(
                        starts,
                        row["actualarrival"]
                    )
                    - bisect_right(
                        ends,
                        row["actualdeparture"]
                    )
                    - 1
                )

                if overlap_count > 0:

                    original_overlap_pairs += overlap_count

                    overlapping_flights.append({
                        **row,
                        "overlap_count": overlap_count
                    })

            # Compare scheduled and actual durations
            def duration_difference(row):

                scheduled_start = row["scheduleddeparture"]
                scheduled_end = row["scheduledarrival"]

                if (
                    scheduled_start is None
                    or scheduled_end is None
                    or scheduled_end <= scheduled_start
                ):
                    return float("inf")

                scheduled_duration = (
                    scheduled_end - scheduled_start
                ).total_seconds()

                actual_duration = (
                    row["actualarrival"]
                    - row["actualdeparture"]
                ).total_seconds()

                return abs(
                    actual_duration - scheduled_duration
                )

            # Prioritize flights with consistent information
            rows.sort(
                key=lambda row: (
                    not row["br17_valid"],
                    row["flightid"] not in accepted_ids,
                    duration_difference(row),
                    row["actualarrival"],
                    row["actualdeparture"],
                    row["flightid"]
                )
            )

            selected = []
            selected_starts = []

            # Select actual flights without overlaps
            for row in rows:

                start = row["actualdeparture"]
                end = row["actualarrival"]

                position = bisect_left(
                    selected_starts, start
                )

                conflict = None

                # Check the previous accepted flight
                if position > 0:

                    previous = selected[position - 1]

                    if previous["actualarrival"] > start:
                        conflict = previous

                # Check the next accepted flight
                if conflict is None and position < len(selected):

                    following = selected[position]

                    if following["actualdeparture"] < end:
                        conflict = following

                if conflict is not None:

                    rejected_ids.add(row["flightid"])

                    rejected_flights.append({
                        **row,
                        "accepted_scheduled_slot": (
                            row["flightid"] in accepted_ids
                        ),
                        "conflicting_flightid": conflict["flightid"],
                        "rejection_reason": "Overlapping actual flight"
                    })

                else:

                    selected.insert(position, row)
                    selected_starts.insert(position, start)

        original_overlap_pairs //= 2
        save_rejected(
            pl.DataFrame(
                overlapping_flights,
                infer_schema_length=None
            ),
            "overlapping_actual_flights.csv"
        )

        logging.info(
            "Actual flights affected by overlaps %s",
            len(overlapping_flights)
        )

        # Save rejected flights for offline analysis
        rejected_df = pl.DataFrame(
            rejected_flights,
            infer_schema_length=None
        )

        save_rejected(
            rejected_df,
            "br16_rejected_actual_flights.csv"
        )

        # Remove rejected flights from the measure calculation
        clean_df = df.filter(
            ~pl.col("flightid").is_in(
                sorted(rejected_ids)
            )
        )

        # Verify record count conservation
        if df.height != clean_df.height + len(rejected_ids):
            raise ValueError(
                "Actual flight record count mismatch"
            )

        # Validate remaining actual flight intervals
        remaining_flights = clean_df.filter(
            pl.col("valid_for_flight_hours")
        ).with_columns(
            pl.col("actualdeparture").str.to_datetime(),
            pl.col("actualarrival").str.to_datetime()
        )

        remaining_overlaps = 0

        for aircraft_df in remaining_flights.partition_by(
            "aircraftregistration"
        ):

            rows = aircraft_df.to_dicts()

            starts = sorted(
                row["actualdeparture"] for row in rows
            )

            ends = sorted(
                row["actualarrival"] for row in rows
            )

            for row in rows:

                remaining_overlaps += (
                    bisect_left(
                        starts,
                        row["actualarrival"]
                    )
                    - bisect_right(
                        ends,
                        row["actualdeparture"]
                    )
                    - 1
                )

        remaining_overlaps //= 2

        if remaining_overlaps != 0:
            raise ValueError(
                "Unresolved actual flight overlaps"
            )

        # Verify that cancelled flights are preserved
        original_cancelled = df.filter(
            pl.col("cancelled")
        ).height

        remaining_cancelled = clean_df.filter(
            pl.col("cancelled")
        ).height

        if original_cancelled != remaining_cancelled:
            raise ValueError(
                "Actual overlap resolution changed cancellations"
            )

        logging.info(
            "Original flight records %s",
            df.height
        )

        logging.info(
            "Original actual overlapping pairs %s",
            original_overlap_pairs
        )

        logging.info(
            "Rejected actual flights %s",
            len(rejected_ids)
        )

        logging.info(
            "Retained flight records %s",
            clean_df.height
        )

        logging.info(
            "Remaining actual flight overlaps %s",
            remaining_overlaps
        )

        logging.info(
            "Cancelled flights preserved %s",
            remaining_cancelled
        )

        return write_df(clean_df)


    # Flight measures

    @task(doc_md="Calculate flight measures using lazy execution")
    def compute_flight_measures(data_path: str):

        non_cancelled = (~pl.col("cancelled")).fill_null(False)

        has_delay_code = (
            pl.col("delaycode").is_not_null()
            & (pl.col("delaycode").cast(pl.String).str.strip_chars() != "")
        ).fill_null(False)

        # Assume the same delay definition for DYR ADD and TDR
        # Count delays greater than 15 minutes and less than 6 hours

        valid_delay = (
            non_cancelled
            & has_delay_code
            & (pl.col("delay_minutes") > 15)
            & (pl.col("delay_minutes") < 360)
        ).fill_null(False)

        query = (
            load_df_lazy(data_path, schema_overrides={"delaycode": pl.String})

            .with_columns(
                pl.col("actualdeparture").str.to_datetime(strict=False),
                pl.col("actualarrival").str.to_datetime(strict=False),
                pl.col("scheduleddeparture").str.to_datetime(strict=False),
                pl.col("timeID").str.to_date(strict=False)
            )

            # Convert the time differences to hours and minutes
            .with_columns(
                (
                    (pl.col("actualarrival") - pl.col("actualdeparture"))
                    .dt.total_microseconds() / 3_600_000_000
                ).alias("actual_flight_hours"),

                (
                    (pl.col("actualdeparture") - pl.col("scheduleddeparture"))
                    .dt.total_microseconds() / 60_000_000
                ).alias("delay_minutes")
            )

            .with_columns(
                pl.when(pl.col("valid_for_flight_hours").fill_null(False))
                .then(pl.col("actual_flight_hours"))
                .otherwise(0.0).alias("flightHours"),

                non_cancelled.cast(pl.Int64).alias("flightCycles"),

                valid_delay.cast(pl.Int64).alias("delays"),

                pl.when(valid_delay)
                .then(pl.col("delay_minutes"))
                .otherwise(0.0).alias("delayedMinutes"),

                pl.col("cancelled").fill_null(False)
                .cast(pl.Int64).alias("cancellations")
            )

            .select(
                "flightid",
                pl.col("aircraftregistration").alias("aircraftID"),
                "timeID",
                *FLIGHT_MEASURES
            )
        )

        if logging.getLogger().isEnabledFor(logging.DEBUG):
            logging.debug(
                "Polars execution plan\n%s",
                query.explain(engine="streaming")
            )

        result_df = query.collect(engine="streaming")

        for measure in FLIGHT_MEASURES:
            logging.info(
                "%s total %s",
                measure, result_df[measure].sum()
            )

        return write_df(result_df)


    @task(doc_md="Aggregate flight measures by aircraft and day using lazy execution")
    def aggregate_flight_measures(data_path: str):

        source = load_df_lazy(data_path)

        # Create one record per aircraft and day
        query = (
            source
            .with_columns(
                pl.col("timeID").str.to_date(strict=False)
            )
            .group_by(["aircraftID", "timeID"])
            .agg(pl.col(FLIGHT_MEASURES).sum())
            .sort(["aircraftID", "timeID"])
        )

        if logging.getLogger().isEnabledFor(logging.DEBUG):
            logging.debug(
                "Polars execution plan\n%s",
                query.explain(engine="streaming")
            )

        # Calculate the totals before aggregation
        totals_query = source.select(
            pl.len().alias("record_count"),
            pl.col(FLIGHT_MEASURES).sum()
        )

        # Execute both lazy queries together
        df_agg, original_totals = pl.collect_all(
            [query, totals_query],
            engine="streaming"
        )

        # Validate daily primary keys
        invalid_keys = df_agg.filter(
            pl.col("aircraftID").is_null()
            | pl.col("timeID").is_null()
            | (pl.col("aircraftID").str.strip_chars() == "")
            | pl.struct(["aircraftID", "timeID"]).is_duplicated()
        )

        save_rejected(invalid_keys, "invalid_daily_flight_keys.csv")

        if invalid_keys.height > 0:
            raise ValueError("Invalid daily flight primary keys")
        
        # Validate aggregated flight measures
        invalid_measures = df_agg.filter(
            pl.any_horizontal([
                pl.col(measure).is_null()
                | ~pl.col(measure).is_finite()
                | (pl.col(measure) < 0)
                for measure in FLIGHT_MEASURES
            ]).fill_null(True)
            | (pl.col("delays") > pl.col("flightCycles"))
        )

        save_rejected(
            invalid_measures,
            "invalid_daily_flight_measures.csv"
        )

        if invalid_measures.height > 0:
            raise ValueError("Invalid daily flight measures")

        logging.info("Daily flight measure validation passed")

        # Check that aggregation preserves all measure totals
        for measure in FLIGHT_MEASURES:

            original_total = original_totals[measure][0]
            aggregated_total = df_agg[measure].sum()

            if abs(original_total - aggregated_total) > 0.000001:
                raise ValueError(
                    f"Aggregation changed the total of {measure}"
                )

            logging.info(
                "%s total preserved %s",
                measure, aggregated_total
            )

        logging.info(
            "Aggregated %s flights into %s daily records",
            original_totals["record_count"][0], df_agg.height
        )

        return write_df(df_agg)


    # Workflow orchestration

    flights_df = load_AIMS_flights()
    slots_df = load_AIMS_slots()

    # Flight validation
    validated_identifiers = validate_flight_identifiers(
        flights_df
    )

    validated_flights = validate_flight_data(
        validated_identifiers
    )

    # Slot validation
    slots_br13 = clean_BR13(slots_df)

    maintenance_br16 = clean_BR16(
        slots_br13,
        validated_flights
    )

    # Resolve actual flight overlaps
    resolved_flights = resolve_actual_flight_overlaps(
        validated_flights,
        maintenance_br16
    )

    # Calculate and aggregate flight measures
    flight_measures = compute_flight_measures(
        resolved_flights
    )

    daily_flight_measures = aggregate_flight_measures(
        flight_measures
    )

etl_dag()