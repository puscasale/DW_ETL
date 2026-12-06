
import os
import logging
import polars as pl
import pendulum

from bisect import bisect_left, bisect_right
from airflow.sdk import dag, task, get_current_context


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

def load_df(data_path: str) -> pl.DataFrame:
    return pl.read_csv(data_path, infer_schema_length=None)


def write_df(df: pl.DataFrame, index=0) -> str:
    task_id = get_current_context()["task"].task_id

    os.makedirs(STAGING_AREA_PATH, exist_ok=True)

    path = f"{STAGING_AREA_PATH}/{task_id}_{index}.csv"
    df.write_csv(path)

    return path


def save_rejected(df: pl.DataFrame, filename: str):
    if df.height > 0:
        os.makedirs(REJECTED_RECORDS_PATH, exist_ok=True)
        df.write_csv(f"{REJECTED_RECORDS_PATH}/{filename}")


def extract_aims(table: str) -> str:
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    hook = PostgresHook(postgres_conn_id="AIMS")

    with hook.get_conn() as conn:
        df = pl.read_database(
            query=f"SELECT * FROM {table}",
            connection=conn,
            infer_schema_length=None
        )

    logging.info("%s extracted: %s records", table, df.height)

    return write_df(df)


@dag(
    dag_id="ACME_AIMS_ETL",
    schedule=None,
    tags=["ETL"],
    doc_md="ETL workflow for AircraftUtilization",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False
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

    @task(doc_md="BR11: Validate FlightID uniqueness")
    def clean_BR11(data_path: str):

        df = load_df(data_path)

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
            "BR11 - Input: %s, Duplicates: %s, Invalid: %s, Valid: %s",
            df.height, duplicates.height, invalid_df.height, clean_df.height
        )

        return write_df(clean_df)


    @task(doc_md="BR12: Validate FlightID format and consistency")
    def clean_BR12(data_path: str):

        df = load_df(data_path)

        pattern = r"^[0-9]{6}-[A-Z]{3}-[A-Z]{3}-[0-9]{4}-[A-Z]{2}-[A-Z]{3}$"
        scheduled = pl.col("scheduleddeparture").str.to_datetime(strict=False)

        # Timezone conversion is used only for FlightID validation.
        df_checked = df.with_columns(
            pl.col("flightid").str.contains(pattern)
            .fill_null(False).alias("valid_format"),

            pl.col("flightid").str.slice(0, 6).alias("encoded_date"),
            pl.col("flightid").str.slice(-6, 6).alias("encoded_aircraft"),

            scheduled.dt.strftime("%d%m%y").alias("scheduled_date"),

            scheduled.dt.replace_time_zone(
                "Europe/Madrid",
                ambiguous="null",
                non_existent="null"
            ).dt.convert_time_zone("UTC")
            .dt.strftime("%d%m%y").alias("utc_date")
        )

        df_checked = df_checked.with_columns(
            (
                pl.col("encoded_aircraft") == pl.col("aircraftregistration")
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
        clean_df = df_checked.filter(~invalid_mask).select(df.columns)

        save_rejected(invalid_df, "br12_invalid_flight_ids.csv")

        logging.info("BR12 - Input: %s", df.height)
        logging.info("BR12 - Invalid format: %s",
                     df_checked.filter(~pl.col("valid_format")).height)
        logging.info("BR12 - Aircraft mismatches: %s",
                     df_checked.filter(~pl.col("valid_aircraft")).height)
        logging.info("BR12 - Original date mismatches: %s",
                     df_checked.filter(original_mismatch).height)
        logging.info("BR12 - UTC date mismatches: %s",
                     df_checked.filter(utc_mismatch).height)
        logging.info("BR12 - Invalid: %s, Valid: %s",
                     invalid_df.height, clean_df.height)

        return write_df(clean_df)


    @task(doc_md="BR13: Validate scheduled slot durations")
    def clean_BR13(data_path: str):

        df = load_df(data_path)

        departure = pl.col("scheduleddeparture").str.to_datetime(strict=False)
        arrival = pl.col("scheduledarrival").str.to_datetime(strict=False)

        valid_mask = (arrival > departure).fill_null(False)

        invalid_df = df.filter(~valid_mask)
        clean_df = df.filter(valid_mask)

        save_rejected(invalid_df, "br13_invalid_slots.csv")

        logging.info(
            "BR13 - Input: %s, Invalid: %s, Valid: %s",
            df.height, invalid_df.height, clean_df.height
        )

        return write_df(clean_df)


    @task(doc_md="BR14: Validate maximum flight duration")
    def clean_BR14(data_path: str):

        df = load_df(data_path)

        departure = pl.col("actualdeparture").str.to_datetime(strict=False)
        arrival = pl.col("actualarrival").str.to_datetime(strict=False)

        invalid_mask = (
            (~pl.col("cancelled"))
            & ((arrival - departure) > pl.duration(hours=24))
        ).fill_null(False)

        invalid_df = df.filter(invalid_mask)

        save_rejected(invalid_df, "br14_invalid_duration.csv")

        # Retain flights for measures other than FlightHours.
        clean_df = df.with_columns(
            (~invalid_mask).alias("br14_valid")
        )

        logging.info(
            "BR14 - Input: %s, Exceeding 24h: %s, Retained: %s",
            df.height, invalid_df.height, clean_df.height
        )

        return write_df(clean_df)


    @task(doc_md="BR15: Assign flights to scheduled departure date")
    def transform_BR15(data_path: str):

        df = load_df(data_path)

        # Preserve the original scheduled departure date for aggregation.
        df = df.with_columns(
            pl.col("scheduleddeparture")
            .str.to_datetime(strict=False)
            .dt.date().alias("timeID")
        )

        different_dates = df.filter(
            (~pl.col("cancelled"))
            & (
                pl.col("actualdeparture")
                .str.to_datetime(strict=False).dt.date()
                != pl.col("timeID")
            )
        )

        missing_dates = df.filter(pl.col("timeID").is_null())

        if missing_dates.height > 0:
            save_rejected(missing_dates, "br15_missing_time_ids.csv")
            raise ValueError("BR15: Missing scheduled departure dates.")

        logging.info(
            "BR15 - Records: %s, Different departure dates: %s, Missing dates: %s",
            df.height, different_dates.height, missing_dates.height
        )

        return write_df(df)


    @task(doc_md="BR16: Detect overlaps and merge maintenance intervals")
    def clean_BR16(data_path: str):

        df = load_df(data_path)

        slot_type = None

        for column in df.columns:
            values = df.get_column(column).unique().to_list()

            if "Flight" in values and "Maintenance" in values:
                slot_type = column
                break

        if slot_type is None:
            raise ValueError("Slot type column was not found.")

        df_sorted = df.with_columns(
            pl.col("scheduleddeparture").str.to_datetime(),
            pl.col("scheduledarrival").str.to_datetime()
        ).sort(["aircraftregistration", "scheduleddeparture"])

        overlapping_slots = []
        merged_maintenance = []

        ff_pairs = 0
        mm_pairs = 0
        fm_pairs = 0

        for aircraft_df in df_sorted.partition_by("aircraftregistration"):

            rows = aircraft_df.to_dicts()

            flights = [
                row for row in rows if row[slot_type] == "Flight"
            ]

            maintenance = [
                row for row in rows if row[slot_type] == "Maintenance"
            ]

            flight_starts = sorted(r["scheduleddeparture"] for r in flights)
            flight_ends = sorted(r["scheduledarrival"] for r in flights)

            maintenance_starts = sorted(
                r["scheduleddeparture"] for r in maintenance
            )
            maintenance_ends = sorted(
                r["scheduledarrival"] for r in maintenance
            )

            # Binary search avoids comparing every pair of slots.
            for row in rows:

                start = row["scheduleddeparture"]
                end = row["scheduledarrival"]

                overlapping_flights = (
                    bisect_left(flight_starts, end)
                    - bisect_right(flight_ends, start)
                )

                overlapping_maintenance = (
                    bisect_left(maintenance_starts, end)
                    - bisect_right(maintenance_ends, start)
                )

                if row[slot_type] == "Flight":
                    overlapping_flights -= 1
                    ff_pairs += overlapping_flights
                    fm_pairs += overlapping_maintenance

                elif row[slot_type] == "Maintenance":
                    overlapping_maintenance -= 1
                    mm_pairs += overlapping_maintenance

                if overlapping_flights > 0 or overlapping_maintenance > 0:
                    overlapping_slots.append({
                        **row,
                        "overlapping_flights": overlapping_flights,
                        "overlapping_maintenance": overlapping_maintenance
                    })

            if not maintenance:
                continue

            aircraft_id = maintenance[0]["aircraftregistration"]
            current_start = maintenance[0]["scheduleddeparture"]
            current_end = maintenance[0]["scheduledarrival"]

            # Merge maintenance intervals to prevent double counting.
            for row in maintenance[1:]:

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

        # Same-type overlaps are counted twice.
        ff_pairs //= 2
        mm_pairs //= 2

        if overlapping_slots:
            save_rejected(
                pl.DataFrame(overlapping_slots, infer_schema_length=None),
                "br16_overlapping_slots.csv"
            )

        merged_df = pl.DataFrame(
            merged_maintenance,
            schema={
                "aircraftregistration": pl.String,
                "scheduleddeparture": pl.Datetime("us"),
                "scheduledarrival": pl.Datetime("us")
            }
        ).with_columns(
            (
                (pl.col("scheduledarrival") - pl.col("scheduleddeparture"))
                .dt.total_microseconds() / 3_600_000_000
            ).alias("maintenance_hours")
        )

        logging.info("BR16 - Slot type column: %s", slot_type)
        logging.info("BR16 - Input slots: %s", df.height)
        logging.info("BR16 - Overlapping slots: %s", len(overlapping_slots))
        logging.info("BR16 - Flight-Flight pairs: %s", ff_pairs)
        logging.info("BR16 - Maintenance-Maintenance pairs: %s", mm_pairs)
        logging.info("BR16 - Flight-Maintenance pairs: %s", fm_pairs)
        logging.info("BR16 - Original maintenance slots: %s",
                     df.filter(pl.col(slot_type) == "Maintenance").height)
        logging.info("BR16 - Merged maintenance intervals: %s", merged_df.height)

        return write_df(merged_df)


    @task(doc_md="BR17: Validate departure and arrival airports")
    def clean_BR17(data_path: str):

        df = load_df(data_path)

        df_checked = df.with_columns(
            pl.col("flightid").str.slice(7, 3)
            .alias("encoded_departure_airport"),

            pl.col("flightid").str.slice(11, 3)
            .alias("encoded_arrival_airport")
        )

        valid_mask = (
            (pl.col("encoded_departure_airport") == pl.col("departureairport"))
            & (pl.col("encoded_arrival_airport") == pl.col("arrivalairport"))
        ).fill_null(False)

        invalid_df = df_checked.filter(~valid_mask)

        save_rejected(invalid_df, "br17_airport_mismatches.csv")

        # Airport mismatches may represent diverted flights.
        clean_df = df_checked.with_columns(
            valid_mask.alias("br17_valid")
        ).select(df.columns + ["br17_valid"])

        logging.info(
            "BR17 - Input: %s, Airport mismatches: %s, Retained: %s",
            df.height, invalid_df.height, clean_df.height
        )

        return write_df(clean_df)


    @task(doc_md="BR18: Validate actual flight durations")
    def clean_BR18(data_path: str):

        df = load_df(data_path)

        departure = pl.col("actualdeparture").str.to_datetime(strict=False)
        arrival = pl.col("actualarrival").str.to_datetime(strict=False)

        non_cancelled = (~pl.col("cancelled")).fill_null(False)
        valid_duration = (arrival > departure).fill_null(False)

        invalid_df = df.filter(non_cancelled & ~valid_duration)

        save_rejected(invalid_df, "br18_invalid_flight_times.csv")

        # Invalid durations are excluded only from FlightHours.
        clean_df = df.with_columns(
            valid_duration.alias("br18_valid"),

            (
                non_cancelled
                & valid_duration
                & pl.col("br14_valid").fill_null(False)
            ).alias("valid_for_flight_hours")
        )

        logging.info("BR18 - Input: %s", df.height)
        logging.info("BR18 - Cancelled flights: %s",
                     df.filter(pl.col("cancelled")).height)
        logging.info("BR18 - Non-cancelled flights: %s",
                     df.filter(non_cancelled).height)
        logging.info("BR18 - Invalid actual durations: %s", invalid_df.height)
        logging.info("BR18 - Valid flights for FlightHours: %s",
                     clean_df.filter(pl.col("valid_for_flight_hours")).height)
        logging.info("BR18 - Retained: %s", clean_df.height)

        return write_df(clean_df)


    # Flight measures

    @task(doc_md="Calculate flight measures")
    def compute_flight_measures(data_path: str):

        df = load_df(data_path)

        df = df.with_columns(
            pl.col("actualdeparture").str.to_datetime(strict=False),
            pl.col("actualarrival").str.to_datetime(strict=False),
            pl.col("scheduleddeparture").str.to_datetime(strict=False),
            pl.col("timeID").str.to_date(strict=False)
        )

        df = df.with_columns(
            (
                (pl.col("actualarrival") - pl.col("actualdeparture"))
                .dt.total_microseconds() / 3_600_000_000
            ).alias("actual_flight_hours"),

            (
                (pl.col("actualdeparture") - pl.col("scheduleddeparture"))
                .dt.total_microseconds() / 60_000_000
            ).alias("delay_minutes")
        )

        non_cancelled = (~pl.col("cancelled")).fill_null(False)

        has_delay_code = (
            pl.col("delaycode").is_not_null()
            & (pl.col("delaycode").cast(pl.String).str.strip_chars() != "")
        ).fill_null(False)

        # DYR and ADD use qualifying delays between 15 minutes and 6 hours.
        valid_delay = (
            non_cancelled
            & has_delay_code
            & (pl.col("delay_minutes") > 15)
            & (pl.col("delay_minutes") < 360)
        ).fill_null(False)

        result_df = df.with_columns(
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

        ).select(
            "flightid",
            pl.col("aircraftregistration").alias("aircraftID"),
            "timeID",
            *FLIGHT_MEASURES
        )

        logging.info("Flight measures - Input: %s", df.height)
        logging.info("Flight measures - Flights with delay code: %s",
                     df.filter(non_cancelled & has_delay_code).height)
        logging.info("Flight measures - Delays of exactly 15 minutes: %s",
                     df.filter(non_cancelled & has_delay_code
                               & (pl.col("delay_minutes") == 15)).height)

        for measure in FLIGHT_MEASURES:
            logging.info("Flight measures - %s: %s",
                         measure, result_df[measure].sum())

        logging.info("Flight measures - Output: %s", result_df.height)

        return write_df(result_df)


    @task(doc_md="Aggregate flight measures by aircraft and day")
    def aggregate_flight_measures(data_path: str):

        df = load_df(data_path).with_columns(
            pl.col("timeID").str.to_date(strict=False)
        )

        df_agg = (
            df.group_by(["aircraftID", "timeID"])
            .agg(pl.col(FLIGHT_MEASURES).sum())
            .sort(["aircraftID", "timeID"])
        )

        invalid_keys = df_agg.filter(
            pl.col("aircraftID").is_null()
            | pl.col("timeID").is_null()
            | (pl.col("aircraftID").str.strip_chars() == "")
            | pl.struct(["aircraftID", "timeID"]).is_duplicated()
        )

        if invalid_keys.height > 0:
            save_rejected(invalid_keys, "invalid_daily_flight_keys.csv")
            raise ValueError("Invalid daily flight primary keys.")

        # Validate that aggregation preserves measure totals.
        for measure in FLIGHT_MEASURES:

            original_total = df[measure].sum()
            aggregated_total = df_agg[measure].sum()

            if abs(original_total - aggregated_total) > 0.000001:
                raise ValueError(f"Aggregation changed the total of {measure}.")

            logging.info("Aggregation - %s total preserved: %s",
                         measure, aggregated_total)

        logging.info("Aggregation - Input: %s, Output: %s",
                     df.height, df_agg.height)

        logging.info("Aggregation - Aircraft: %s, Dates: %s",
                     df_agg["aircraftID"].n_unique(),
                     df_agg["timeID"].n_unique())

        logging.info("Aggregation - Date range: %s to %s",
                     df_agg["timeID"].min(), df_agg["timeID"].max())

        logging.info("Aggregation - Invalid keys: %s", invalid_keys.height)

        return write_df(df_agg)


    # Workflow orchestration

    flights_df = load_AIMS_flights()
    slots_df = load_AIMS_slots()

    flights_br11 = clean_BR11(flights_df)
    flights_br12 = clean_BR12(flights_br11)
    flights_br14 = clean_BR14(flights_br12)
    flights_br15 = transform_BR15(flights_br14)
    flights_br17 = clean_BR17(flights_br15)
    flights_br18 = clean_BR18(flights_br17)

    flight_measures = compute_flight_measures(flights_br18)
    daily_flight_measures = aggregate_flight_measures(flight_measures)

    slots_br13 = clean_BR13(slots_df)
    maintenance_br16 = clean_BR16(slots_br13)


etl_dag()
