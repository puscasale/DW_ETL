import os
import logging
import polars as pl
import pendulum
from datetime import timedelta
from airflow.sdk import dag, task, get_current_context


STAGING_AREA_PATH = os.environ.get(
    "STAGING_AREA_PATH", "./staging_area"
)

SOURCE_DATA_PATH = os.environ.get(
    "SOURCE_DATA_PATH", "./data_sources"
)

INVALID_RECORDS_PATH = os.environ.get(
    "INVALID_RECORDS_PATH", "./invalid_records"
)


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


def save_invalid_records(df: pl.DataFrame, filename: str):
    context = get_current_context()

    dag_id = context["dag"].dag_id
    run_id = context["run_id"]

    run_path = os.path.join(
        INVALID_RECORDS_PATH,
        dag_id,
        run_id
    )

    path = os.path.join(run_path, filename)

    if df.height > 0:
        os.makedirs(run_path, exist_ok=True)
        atomic_write_csv(df, path)

        logging.info(
            "Audit file %s saved with %s records",
            filename,
            df.height
        )

    elif os.path.exists(path):
        os.remove(path)
        logging.info("Old audit file removed %s", filename)


def extract_amos(sql: str, table: str) -> str:
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from contextlib import closing

    hook = PostgresHook(postgres_conn_id="AMOS")

    with closing(hook.get_conn()) as conn:
        df = pl.read_database(
            query=sql,
            connection=conn,
            infer_schema_length=None
        )

    logging.info(
        "%s extracted %s records",
        table,
        df.height
    )

    return write_df(df)# DAG definition

@dag(
    dag_id="ACME_AMOS_ETL",
    schedule=None,
    tags=["ETL"],
    doc_md="ETL workflow for AMOS operational data",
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
    @task(doc_md="Reuse AIMS flight extraction for BR8 and BR9")
    def load_AIMS_reference():

        context = get_current_context()

        aims_run_id = (
            context["dag_run"].conf or {}
        ).get("aims_run_id")

        if not aims_run_id:
            raise ValueError("Missing AIMS run ID")

        data_path = os.path.join(
            STAGING_AREA_PATH,
            "ACME_AIMS_ETL",
            aims_run_id,
            "load_AIMS_flights_0.csv"
        )

        if not os.path.isfile(data_path):
            raise FileNotFoundError(data_path)

        # Reuse the original AIMS extraction checkpoint
        df = (
            load_df_lazy(
                data_path,
                schema_overrides={
                    "flightid": pl.String,
                    "aircraftregistration": pl.String,
                    "scheduleddeparture": pl.String,
                    "delaycode": pl.String,
                    "cancelled": pl.Boolean,
                    "actualdeparture": pl.String,
                    "actualarrival": pl.String
                }
            )
            .select(
                "flightid",

                pl.col("aircraftregistration")
                .alias("aims_aircraft"),

                pl.col("scheduleddeparture")
                .str.to_datetime(strict=False)
                .dt.date()
                .alias("aims_flight_date"),

                pl.col("scheduleddeparture")
                .alias("aims_scheduleddeparture"),

                pl.col("delaycode")
                .alias("aims_delaycode"),

                pl.col("cancelled")
                .alias("aims_cancelled"),

                pl.col("actualdeparture")
                .alias("aims_actualdeparture"),

                pl.col("actualarrival")
                .alias("aims_actualarrival")
            )
            .collect(engine="streaming")
        )

        # Validate reference identifiers
        invalid_keys = df.filter(
            pl.col("flightid").is_null()
            | (pl.col("flightid").str.strip_chars() == "")
            | pl.col("flightid").is_duplicated()
        )

        save_invalid_records(
            invalid_keys,
            "invalid_aims_reference_keys.csv"
        )

        if invalid_keys.height > 0:
            raise ValueError("Invalid AIMS reference keys")

        logging.info("AIMS run ID: %s", aims_run_id)

        logging.info(
            "AIMS reference reused from checkpoint: %s",
            data_path
        )

        logging.info(
            "AIMS reference loaded flights: %s",
            df.height
        )

        return write_df(df)
    
    @task(doc_md="Load cleaned AIMS flights for reconciliation")
    def load_cleaned_AIMS_flights():

        context = get_current_context()

        aims_run_id = (
            context["dag_run"].conf or {}
        ).get("aims_run_id")

        if not aims_run_id:
            raise ValueError("Missing AIMS run ID")

        data_path = os.path.join(
            STAGING_AREA_PATH,
            "ACME_AIMS_ETL",
            aims_run_id,
            "resolve_actual_flight_overlaps_0.csv"
        )

        if not os.path.isfile(data_path):
            raise FileNotFoundError(data_path)

        df = load_df(
            data_path,
            schema_overrides={
                "flightid": pl.String,
                "aircraftregistration": pl.String,
                "delaycode": pl.String,
                "cancelled": pl.Boolean
            }
        )

        # Match the reconciliation input schema
        df = df.select(
            "flightid",

            pl.col("aircraftregistration")
            .alias("aims_aircraft"),

            pl.col("scheduleddeparture")
            .str.to_datetime(strict=False)
            .dt.date()
            .alias("aims_flight_date"),

            pl.col("delaycode")
            .alias("aims_delaycode"),

            pl.col("cancelled")
            .alias("aims_cancelled"),

            pl.col("actualdeparture")
            .alias("aims_actualdeparture"),

            pl.col("actualarrival")
            .alias("aims_actualarrival")
        )

        logging.info("AIMS run ID %s", aims_run_id)

        logging.info(
            "Cleaned AIMS flight records %s",
            df.height
        )

        return write_df(df)

    @task(doc_md="Load cleaned AIMS maintenance slots")
    def load_AIMS_maintenance_slots():

        context = get_current_context()

        aims_run_id = (
            context["dag_run"].conf or {}
        ).get("aims_run_id")

        if not aims_run_id:
            raise ValueError("Missing AIMS run ID")

        data_path = os.path.join(
            STAGING_AREA_PATH,
            "ACME_AIMS_ETL",
            aims_run_id,
            "clean_BR16_0.csv"
        )

        if not os.path.isfile(data_path):
            raise FileNotFoundError(data_path)

        df = load_df(data_path).select(
            "aircraftregistration",
            "scheduleddeparture",
            "scheduledarrival"
        )

        logging.info("AIMS run ID %s", aims_run_id)

        logging.info(
            "Cleaned AIMS maintenance intervals %s",
            df.height
        )

        return write_df(df)

    @task(doc_md="Load TechnicalLogBookOrders from AMOS")
    def load_AMOS_logbook():

        sql = """
            SELECT
                workorderid,
                aircraftregistration,
                executiondate,
                executionplace,
                workpackage,
                kind::text AS kind,
                reporteurclass::text AS reporteurclass,
                reporteurid,
                due,
                deferred,
                mel::text AS mel,
                reportingdate
            FROM ONLY public.technicallogbookorders
        """

        return extract_amos(sql, "TechnicalLogBookOrders")

    @task(doc_md="Load MaintenanceEvents from AMOS")
    def load_AMOS_maintenance():

        sql = """
            SELECT
                maintenanceid,
                aircraftregistration,
                airport,
                subsystem,
                starttime,
                duration::text AS duration,
                kind::text AS kind,
                starttime + duration AS endtime
            FROM ONLY public.maintenanceevents
        """

        return extract_amos(sql, "MaintenanceEvents")

    @task(doc_md="Load OperationInterruption from AMOS")
    def load_AMOS_interruption():

        sql = """
            SELECT
                maintenanceid,
                aircraftregistration,
                airport,
                subsystem,
                starttime,
                duration::text AS duration,
                kind::text AS kind,
                starttime + duration AS endtime,
                flightid,
                departure,
                delaycode
            FROM ONLY public.operationinterruption
        """

        return extract_amos(sql, "OperationInterruption")
    @task(doc_md="Load maintenance personnel airport lookup")
    def load_personnel_lookup():

        data_path = os.path.join(
            SOURCE_DATA_PATH,
            "maintenance-personnel-airport-lookup.csv"
        )

        df = pl.read_csv(
            data_path,
            separator=";",
            infer_schema_length=None,
            schema_overrides={
                "reporteurid": pl.Int64,
                "airport": pl.String
            }
        )

        logging.info(
            "Personnel lookup extracted records: %s",
            df.height
        )

        # Validate lookup quality
        invalid_mask = (
            pl.col("reporteurid").is_null()
            | pl.col("reporteurid").is_duplicated()
            | pl.col("airport").is_null()
            | (
                pl.col("airport")
                .str.strip_chars()
                .str.len_chars() != 3
            )
        ).fill_null(True)

        invalid_df = df.filter(invalid_mask)

        save_invalid_records(
            invalid_df,
            "invalid_personnel_lookup.csv"
        )

        if invalid_df.height > 0:
            raise ValueError(
                "Invalid maintenance personnel lookup"
            )

        logging.info(
            "Personnel lookup valid records: %s",
            df.height
        )

        return write_df(df)
    # Data cleaning and validation
    @task(doc_md="BR2 Validate WorkOrderID uniqueness")
    def clean_BR2(data_path: str):

        df = load_df(data_path)

        # Identify identical duplicate records
        duplicates = df.filter(
            ~pl.struct(df.columns).is_first_distinct()
        )

        # Remove identical duplicates
        df_unique = df.unique(maintain_order=True)

        # Identify missing and conflicting WorkOrderIDs
        invalid_mask = (
            pl.col("workorderid").is_null()
            | pl.col("workorderid").is_duplicated()
        )

        invalid_df = df_unique.filter(invalid_mask)
        clean_df = df_unique.filter(~invalid_mask)

        # Save removed records for offline analysis
        save_invalid_records(
            duplicates,
            "br2_identical_duplicates.csv"
        )

        save_invalid_records(
            invalid_df,
            "br2_invalid_workorders.csv"
        )

        logging.info(
            "BR2 identical duplicates: %s",
            duplicates.height
        )

        logging.info(
            "BR2 missing or conflicting records: %s",
            invalid_df.height
        )

        logging.info(
            "BR2 valid logbook records: %s",
            clean_df.height
        )

        return write_df(clean_df)

    @task(doc_md="BR3 Validate maintenance identifiers")
    def validate_BR3(data_path: str, source_prefix: str):

        schema = (
            {"delaycode": pl.String}
            if source_prefix == "OI"
            else None
        )

        df = load_df(data_path, schema_overrides=schema)

        # Validate identifier uniqueness within each source
        invalid_mask = (
            pl.col("maintenanceid").is_null()
            | pl.col("maintenanceid").is_duplicated()
        )

        invalid_df = df.filter(invalid_mask)

        save_invalid_records(
            invalid_df,
            f"br3_invalid_ids_{source_prefix}.csv"
        )

        logging.info(
            "BR3 %s invalid identifiers: %s",
            source_prefix,
            invalid_df.height
        )

        if invalid_df.height > 0:
            raise ValueError(
                f"BR3 Invalid maintenance identifiers in {source_prefix}"
            )

        # Create source-specific identifiers
        clean_df = df.with_columns(
            pl.concat_str([
                pl.lit(source_prefix + "_"),
                pl.col("maintenanceid").cast(pl.String)
            ]).alias("maintenance_key")
        )

        logging.info(
            "BR3 %s valid records: %s",
            source_prefix,
            clean_df.height
        )

        return write_df(clean_df)
    @task(doc_md="Validate technical logbook reporting dates")
    def validate_reporting_dates(data_path: str):

        from datetime import date

        # Reference date for the current project snapshot
        cutoff_date = date.fromisoformat(
            os.environ.get(
                "AMOS_REPORTING_CUTOFF",
                "2026-12-09"
            )
        )

        df = load_df(
            data_path,
            schema_overrides={
                "reportingdate": pl.String
            }
        )

        df = df.with_columns(
            pl.col("reportingdate")
            .str.to_date(strict=False)
            .alias("parsed_reportingdate")
        )

        # Identify invalid or future reporting dates
        df = df.with_columns(
            pl.when(
                pl.col("parsed_reportingdate").is_null()
            )
            .then(pl.lit("Missing or invalid reporting date"))

            .when(
                pl.col("parsed_reportingdate") > cutoff_date
            )
            .then(pl.lit("Future reporting date"))

            .otherwise(pl.lit(None, dtype=pl.String))
            .alias("rejection_reason")
        )

        # Preserve rejected records for offline analysis
        invalid_df = df.filter(
            pl.col("rejection_reason").is_not_null()
        )

        save_invalid_records(
            invalid_df,
            "invalid_logbook_reporting_dates.csv"
        )

        # Retain valid records
        clean_df = df.filter(
            pl.col("rejection_reason").is_null()
        ).drop([
            "parsed_reportingdate",
            "rejection_reason"
        ])

        # Verify record conservation
        if clean_df.height + invalid_df.height != df.height:
            raise ValueError(
                "Reporting date validation changed record count"
            )

        logging.info(
            "Reporting date cutoff: %s",
            cutoff_date
        )

        logging.info(
            "Original logbook records: %s",
            df.height
        )

        logging.info(
            "Rejected reporting dates: %s",
            invalid_df.height
        )

        logging.info(
            "Retained logbook records: %s",
            clean_df.height
        )

        return write_df(clean_df)
    @task(doc_md="BR5 Validate reporter identifiers and roles")
    def validate_BR5(data_path: str):

        df = load_df(data_path)

        # Validate reporteurclass
        invalid_class = (
            ~pl.col("reporteurclass")
            .is_in(["PIREP", "MAREP"])
            .fill_null(False)
        )

        # Validate reporter identifiers
        invalid_id = (
            pl.col("reporteurid").is_null()
            | (
                pl.col("reporteurid")
                .cast(pl.String)
                .str.len_chars() > 6
            )
        ).fill_null(True)

        invalid_mask = invalid_class | invalid_id

        invalid_df = df.filter(invalid_mask)
        clean_df = df.filter(~invalid_mask)

        save_invalid_records(
            invalid_df,
            "br5_invalid_reporters.csv"
        )

        # Check for identifiers shared between roles
        shared_ids = (
            clean_df
            .group_by("reporteurid")
            .agg(
                pl.col("reporteurclass")
                .n_unique()
                .alias("role_count")
            )
            .filter(pl.col("role_count") > 1)
        )

        conflicts = clean_df.join(
            shared_ids.select("reporteurid"),
            on="reporteurid",
            how="semi"
        )

        save_invalid_records(
            conflicts,
            "br5_conflicting_reporter_ids.csv"
        )

        if shared_ids.height > 0:
            raise ValueError(
                "BR5 Reporter IDs shared between roles"
            )

        # Map source attributes to target attributes
        clean_df = clean_df.with_columns(
            pl.col("reporteurid")
            .cast(pl.String)
            .alias("personID"),

            pl.when(pl.col("reporteurclass") == "PIREP")
            .then(pl.lit("P"))
            .otherwise(pl.lit("M"))
            .alias("role")
        )

        logging.info(
            "BR5 invalid reporter records: %s",
            invalid_df.height
        )

        logging.info(
            "BR5 shared reporter IDs: %s",
            shared_ids.height
        )

        logging.info(
            "BR5 valid reports: %s",
            clean_df.height
        )

        logging.info(
            "BR5 distinct reporters: %s",
            clean_df["personID"].n_unique()
        )

        return write_df(clean_df)

    @task(doc_md="BR6 Validate MEL categories and repair deadlines")
    def validate_BR6(data_path: str):

        df = load_df(
            data_path,
            schema_overrides={"personID": pl.String}
        )

        # Parse dates and define allowed repair delays
        df_checked = df.with_columns(
            pl.col("reportingdate").str.to_date(strict=False),
            pl.col("due").str.to_date(strict=False),

            pl.when(pl.col("mel") == "A").then(3)
            .when(pl.col("mel") == "B").then(10)
            .when(pl.col("mel") == "C").then(30)
            .when(pl.col("mel") == "D").then(120)
            .otherwise(None)
            .alias("allowed_days")
        )

        # Calculate the actual repair deadline interval
        df_checked = df_checked.with_columns(
            (pl.col("due") - pl.col("reportingdate"))
            .dt.total_days()
            .alias("repair_delay_days")
        )

        # Identify invalid MEL categories
        invalid_category = pl.col("allowed_days").is_null()

        # Identify invalid repair deadlines
        invalid_deadline = (
            pl.col("repair_delay_days").is_null()
            | (pl.col("repair_delay_days") < 0)
            | (
                pl.col("repair_delay_days")
                > pl.col("allowed_days")
            )
        ).fill_null(True)

        # Flag records satisfying BR6
        df_checked = df_checked.with_columns(
            (~(invalid_category | invalid_deadline))
            .alias("br6_valid")
        )

        invalid_df = df_checked.filter(
            ~pl.col("br6_valid")
        )

        # Save violations for offline analysis
        save_invalid_records(
            invalid_df,
            "br6_mel_violations.csv"
        )

        logging.info(
            "BR6 invalid MEL categories: %s",
            df_checked.filter(invalid_category).height
        )

        logging.info(
            "BR6 invalid repair deadlines: %s",
            df_checked.filter(invalid_deadline).height
        )

        logging.info(
            "BR6 total affected records: %s",
            invalid_df.height
        )

        logging.info(
            "BR6 retained reports: %s",
            df_checked.height
        )

        # Keep all reports because MEL deadlines
        # are not required for report-count KPIs
        return write_df(df_checked)

    @task(doc_md="BR7 Validate maintenance event airports")
    def validate_BR7(data_path: str, source_prefix: str):

        schema = {"airport": pl.String}

        if source_prefix == "OI":
            schema["delaycode"] = pl.String

        df = load_df(data_path, schema_overrides=schema)

        # Identify missing or empty airport values
        invalid_mask = (
            pl.col("airport").is_null()
            | (pl.col("airport").str.strip_chars() == "")
        ).fill_null(True)

        # Add a BR7 validation flag
        df_checked = df.with_columns(
            (~invalid_mask).alias("br7_valid")
        )

        invalid_df = df_checked.filter(
            ~pl.col("br7_valid")
        )

        # Save affected records for offline analysis
        save_invalid_records(
            invalid_df,
            f"br7_missing_airports_{source_prefix}.csv"
        )

        logging.info(
            "BR7 %s missing airports: %s",
            source_prefix,
            invalid_df.height
        )

        logging.info(
            "BR7 %s retained records: %s",
            source_prefix,
            df_checked.height
        )

        # Retain all maintenance events
        return write_df(df_checked)
    @task(doc_md="BR10 Validate maintenance durations")
    def clean_BR10(data_path: str, source_prefix: str):

        schema = {
            "starttime": pl.String,
            "endtime": pl.String,
            "duration": pl.String,
            "airport": pl.String
        }

        if source_prefix == "OI":
            schema["delaycode"] = pl.String

        df = load_df(data_path, schema_overrides=schema)

        start = pl.col("starttime").str.to_datetime(strict=False)
        end = pl.col("endtime").str.to_datetime(strict=False)

        # Calculate actual maintenance duration
        duration = end - start

        # Validate maintenance kinds and durations
        df_checked = df.with_columns(

            pl.when(
                start.is_null()
                | end.is_null()
                | pl.col("duration").is_null()
            )
            .then(pl.lit("Missing or invalid timestamps"))

            .when(
                ~pl.col("kind").is_in([
                    "Delay",
                    "Safety",
                    "AircraftOnGround",
                    "Maintenance",
                    "Revision"
                ]).fill_null(False)
            )
            .then(pl.lit("Invalid maintenance kind"))

            .when(end < start)
            .then(pl.lit("Negative duration"))

            .when(end == start)
            .then(pl.lit("Zero duration"))

            .when(
                (pl.col("kind") == "Maintenance")
                & (duration > pl.duration(hours=24))
            )
            .then(pl.lit("Maintenance exceeds 24 hours"))

            .when(
                (pl.col("kind") == "Revision")
                & (end > start.dt.offset_by("1mo"))
            )
            .then(pl.lit("Revision exceeds one calendar month"))

            .otherwise(pl.lit(None, dtype=pl.String))

            .alias("br10_reason")
        )

        # Separate valid and invalid records
        invalid_df = df_checked.filter(
            pl.col("br10_reason").is_not_null()
        )

        clean_df = df_checked.filter(
            pl.col("br10_reason").is_null()
        ).drop("br10_reason")

        # Save rejected records for offline analysis
        save_invalid_records(
            invalid_df,
            f"br10_invalid_durations_{source_prefix}.csv"
        )

        # Log the number of violations by reason
        summary = (
            invalid_df
            .group_by("br10_reason")
            .len()
            .sort("br10_reason")
        )

        for row in summary.iter_rows(named=True):
            logging.info(
                "BR10 %s - %s: %s",
                source_prefix,
                row["br10_reason"],
                row["len"]
            )

        logging.info(
            "BR10 %s rejected records: %s",
            source_prefix,
            invalid_df.height
        )

        logging.info(
            "BR10 %s retained records: %s",
            source_prefix,
            clean_df.height
        )

        # Verify that no records disappeared unexpectedly
        if df.height != clean_df.height + invalid_df.height:
            raise ValueError("BR10 Record count mismatch")

        return write_df(clean_df)
    
    @task(doc_md="BR8 and BR9 Validate AMOS flight associations")
    def validate_BR8_BR9(
        interruption_path: str,
        aims_path: str
    ):

        interruption_df = load_df(
            interruption_path,
            schema_overrides={
                "flightid": pl.String,
                "delaycode": pl.String,
                "departure": pl.String,
                "aircraftregistration": pl.String
            }
        )

        aims_df = load_df(
            aims_path,
            schema_overrides={
                "flightid": pl.String,
                "aims_aircraft": pl.String,
                "aims_flight_date": pl.String,
                "aims_delaycode": pl.String,
                "aims_scheduleddeparture": pl.String
            }
        ).with_columns(
            pl.lit(True).alias("aims_found")
        )

        # Derive local and UTC flight dates from AIMS timestamps
        aims_dates = aims_df.with_columns(
            pl.col("aims_scheduleddeparture")
            .str.to_datetime(strict=False)
            .alias("_scheduled_timestamp")
        ).with_columns(
            pl.col("_scheduled_timestamp")
            .dt.strftime("%d%m%y")
            .alias("_local_date"),

            pl.col("_scheduled_timestamp")
            .dt.replace_time_zone(
                "Europe/Madrid",
                ambiguous="latest",
                non_existent="null"
            )
            .dt.convert_time_zone("UTC")
            .dt.strftime("%d%m%y")
            .alias("_utc_date")
        )

        # Identify flights whose encoded date uses UTC
        # and differs from the local scheduled date
        timezone_candidates = aims_dates.filter(
            (
                pl.col("flightid").str.slice(0, 6)
                == pl.col("_utc_date")
            )
            & (
                pl.col("_local_date")
                != pl.col("_utc_date")
            )
        ).select(
            pl.concat_str([
                pl.col("_local_date"),
                pl.col("flightid").str.slice(6)
            ]).alias("flightid"),

            pl.col("flightid")
            .alias("candidate_flightid"),

            pl.col("aims_aircraft")
            .str.strip_chars()
            .alias("_match_aircraft"),

            pl.col("_scheduled_timestamp")
            .dt.date()
            .alias("_match_date")
        )

        # Keep only unambiguous recovery candidates
        recovery_keys = [
            "flightid",
            "_match_aircraft",
            "_match_date"
        ]

        timezone_candidates = timezone_candidates.filter(
            ~pl.struct(recovery_keys).is_duplicated()
        )

        # Preserve existing exact flight associations
        interruption_df = interruption_df.with_columns(
            pl.col("flightid")
            .is_in(aims_df["flightid"].implode())
            .fill_null(False)
            .alias("_exact_flight_match"),

            pl.col("aircraftregistration")
            .str.strip_chars()
            .alias("_match_aircraft"),

            pl.col("starttime")
            .str.to_datetime(strict=False)
            .dt.date()
            .alias("_match_date")
        )

        # Search for a timezone-based alternative FlightID
        df = interruption_df.join(
            timezone_candidates,
            on=recovery_keys,
            how="left",
            validate="m:1"
        )

        # Recover only previously unmatched flight identifiers
        df = df.with_columns(
            (
                ~pl.col("_exact_flight_match")
                & pl.col("candidate_flightid").is_not_null()
            ).alias("flightid_timezone_resolved")
        )

        df = df.with_columns(
            pl.when(pl.col("flightid_timezone_resolved"))
            .then(pl.col("candidate_flightid"))
            .otherwise(pl.col("flightid"))
            .alias("resolved_flightid")
        )

        # Preserve all corrected flight associations
        recovered_flights = df.filter(
            pl.col("flightid_timezone_resolved")
        )

        save_invalid_records(
            recovered_flights,
            "br9_recovered_flight_associations.csv"
        )

        logging.info(
            "FlightID associations recovered through UTC: %s",
            recovered_flights.height
        )

        # Remove temporary matching attributes
        df = df.drop([
            "_exact_flight_match",
            "_match_aircraft",
            "_match_date",
            "candidate_flightid"
        ])

        # Integrate AMOS and AIMS using the resolved FlightID
        df = df.join(
            aims_df.rename({
                "flightid": "resolved_flightid"
            }),
            on="resolved_flightid",
            how="left",
            validate="m:1"
        )

        df = df.with_columns(
            pl.col("aims_found").fill_null(False),

            pl.col("departure")
            .str.to_date(strict=False),

            pl.col("aims_flight_date")
            .str.to_date(strict=False)
        )

        # BR8: Extract original and resolved FlightID dates
        df = df.with_columns(
            pl.col("flightid")
            .str.slice(0, 6)
            .alias("encoded_date"),

            pl.col("resolved_flightid")
            .str.slice(0, 6)
            .alias("resolved_encoded_date"),

            pl.col("departure")
            .dt.strftime("%d%m%y")
            .alias("departure_date")
        )

        # Validate the original AMOS departure date
        df = df.with_columns(
            (
                pl.col("encoded_date")
                == pl.col("departure_date")
            ).fill_null(False).alias("br8_original_valid")
        )

        # Check aircraft consistency across systems
        df = df.with_columns(
            (
                pl.col("aircraftregistration").str.strip_chars()
                == pl.col("aims_aircraft").str.strip_chars()
            ).fill_null(False).alias("aircraft_match")
        )

        # Apply the same timezone convention as AIMS BR12
        df = df.with_columns(
            pl.col("aims_scheduleddeparture")
            .str.to_datetime(strict=False)
            .dt.replace_time_zone(
                "Europe/Madrid",
                ambiguous="latest",
                non_existent="null"
            )
            .dt.convert_time_zone("UTC")
            .dt.date()
            .alias("aims_utc_date")
        )

        # Identify date mismatches explained by timezone differences
        df = df.with_columns(
            (
                (
                    pl.col("resolved_encoded_date")
                    != pl.col("departure_date")
                )
                & pl.col("aims_found")
                & pl.col("aircraft_match")
                & (
                    pl.col("departure")
                    == pl.col("aims_flight_date")
                )
                & (
                    pl.col("aims_utc_date").dt.strftime("%d%m%y")
                    == pl.col("resolved_encoded_date")
                )
            ).fill_null(False).alias("br8_timezone_resolved")
        )

        # Preserve the original departure and derive a consistent date
        df = df.with_columns(
            pl.when(pl.col("br8_timezone_resolved"))
            .then(pl.col("aims_utc_date"))
            .otherwise(pl.col("departure"))
            .alias("resolved_flight_date")
        )

        # Validate the resolved date against the resolved FlightID
        df = df.with_columns(
            (
                pl.col("resolved_flight_date")
                .dt.strftime("%d%m%y")
                == pl.col("resolved_encoded_date")
            ).fill_null(False).alias("br8_valid")
        )

        # Preserve all original BR8 mismatches
        br8_original_invalid = df.filter(
            ~pl.col("br8_original_valid")
        )

        save_invalid_records(
            br8_original_invalid,
            "br8_departure_date_mismatches.csv"
        )

        # Preserve unresolved inconsistencies separately
        br8_invalid = df.filter(
            ~pl.col("br8_valid")
        )

        save_invalid_records(
            br8_invalid,
            "br8_unresolved_date_mismatches.csv"
        )

        logging.info(
            "BR8 original date mismatches: %s",
            br8_original_invalid.height
        )

        logging.info(
            "BR8 original mismatches resolved through UTC: %s",
            df.filter(
                ~pl.col("br8_original_valid")
                & pl.col("br8_valid")
            ).height
        )

        logging.info(
            "BR8 total departure date adjustments: %s",
            df.filter(pl.col("br8_timezone_resolved")).height
        )

        # BR9: Validate flight association and delay code
        df = df.with_columns(
            pl.when(~pl.col("aims_found"))
            .then(pl.lit("Flight not found in AIMS"))

            .when(~pl.col("aircraft_match"))
            .then(pl.lit("Aircraft mismatch"))

            .when(
                pl.col("aims_delaycode").is_null()
                | (
                    pl.col("aims_delaycode")
                    .str.strip_chars() == ""
                )
            )
            .then(pl.lit("AIMS flight has no delay code"))

            .when(
                pl.col("delaycode").is_null()
                | (
                    pl.col("delaycode")
                    .str.strip_chars() == ""
                )
            )
            .then(pl.lit("AMOS delay code missing"))

            .when(
                pl.col("delaycode").str.strip_chars()
                != pl.col("aims_delaycode").str.strip_chars()
            )
            .then(pl.lit("Delay code mismatch"))

            .otherwise(pl.lit(None, dtype=pl.String))

            .alias("br9_reason")
        )

        df = df.with_columns(
            pl.col("br9_reason")
            .is_null()
            .alias("br9_valid")
        )

        br9_invalid = df.filter(
            ~pl.col("br9_valid")
        )

        save_invalid_records(
            br9_invalid,
            "br9_invalid_flight_associations.csv"
        )

        # Log BR9 violations by reason
        summary = (
            br9_invalid
            .group_by("br9_reason")
            .len()
            .sort("br9_reason")
        )

        for row in summary.iter_rows(named=True):
            logging.info(
                "BR9 %s: %s",
                row["br9_reason"],
                row["len"]
            )

        # Verify that the join preserves all records
        if df.height != interruption_df.height:
            raise ValueError(
                "AIMS-AMOS integration changed record count"
            )

        logging.info(
            "BR8 unresolved departure date mismatches: %s",
            br8_invalid.height
        )

        logging.info(
            "BR9 valid flight associations: %s",
            df.filter(pl.col("br9_valid")).height
        )

        logging.info(
            "BR9 invalid flight associations: %s",
            br9_invalid.height
        )

        logging.info(
            "OperationInterruption retained records: %s",
            df.height
        )

        return write_df(df)

    # Integration and transformation
    @task(doc_md="Enrich logbook records with personnel airports")
    def join_personnel_lookup(
        logbook_path: str,
        lookup_path: str
    ):

        logbook_df = load_df(
            logbook_path,
            schema_overrides={
                "reporteurid": pl.Int64,
                "personID": pl.String
            }
        )

        lookup_df = load_df(
            lookup_path,
            schema_overrides={
                "reporteurid": pl.Int64,
                "airport": pl.String
            }
        )

        # Join logbook records with personnel lookup
        joined_df = logbook_df.join(
            lookup_df,
            on="reporteurid",
            how="left",
            validate="m:1"
        )

        # Assign employment airports only to
        # maintenance personnel
        joined_df = joined_df.with_columns(
            pl.when(pl.col("role") == "M")
            .then(pl.col("airport"))
            .otherwise(pl.lit(None, dtype=pl.String))
            .alias("airport")
        )

        # Identify maintenance personnel without airports
        missing_airports = joined_df.filter(
            (pl.col("role") == "M")
            & pl.col("airport").is_null()
        )

        save_invalid_records(
            missing_airports,
            "missing_personnel_airports.csv"
        )

        # Verify that the join preserves all reports
        if joined_df.height != logbook_df.height:
            raise ValueError(
                "Personnel lookup changed logbook record count"
            )

        logging.info(
            "Logbook records before join: %s",
            logbook_df.height
        )

        logging.info(
            "Logbook records after join: %s",
            joined_df.height
        )

        logging.info(
            "Maintenance reports without airport: %s",
            missing_airports.height
        )

        logging.info(
            "Maintenance personnel without airport: %s",
            missing_airports["reporteurid"].n_unique()
        )

        return write_df(joined_df)
    @task(doc_md="Prepare PeopleDimension using lazy execution")
    def prepare_people_dimension(data_path: str):

        query = (
            load_df_lazy(
                data_path,
                schema_overrides={
                    "personID": pl.String,
                    "airport": pl.String,
                    "role": pl.String
                }
            )

            # Select target dimension attributes
            .select(
                pl.col("personID").alias("ID"),
                pl.col("airport"),
                pl.col("role")
            )

            # Keep one copy of each identical person record
            .unique()

            .sort("ID")
        )

        df = query.collect(engine="streaming")

        # Validate dimension primary keys
        invalid_keys = df.filter(
            pl.col("ID").is_null()
            | (pl.col("ID").str.strip_chars() == "")
            | (pl.col("ID").str.len_chars() > 6)
            | pl.col("ID").is_duplicated()
        )

        save_invalid_records(
            invalid_keys,
            "invalid_people_dimension_keys.csv"
        )

        if invalid_keys.height > 0:
            raise ValueError(
                "Invalid PeopleDimension primary keys"
            )

        # Validate target attribute domains
        invalid_attributes = df.filter(
            ~pl.col("role")
            .is_in(["P", "M"])
            .fill_null(False)
            | (
                pl.col("airport").is_not_null()
                & (pl.col("airport").str.len_chars() != 3)
            )
            | (
                (pl.col("role") == "P")
                & pl.col("airport").is_not_null()
            )
        )

        save_invalid_records(
            invalid_attributes,
            "invalid_people_dimension_attributes.csv"
        )

        if invalid_attributes.height > 0:
            raise ValueError(
                "Invalid PeopleDimension attributes"
            )

        logging.info(
            "PeopleDimension total records: %s",
            df.height
        )

        logging.info(
            "PeopleDimension pilots: %s",
            df.filter(pl.col("role") == "P").height
        )

        logging.info(
            "PeopleDimension maintenance personnel: %s",
            df.filter(pl.col("role") == "M").height
        )

        logging.info(
            "PeopleDimension maintenance personnel without airport: %s",
            df.filter(
                (pl.col("role") == "M")
                & pl.col("airport").is_null()
            ).height
        )

        return write_df(df)

    @task(doc_md="Aggregate logbook reports by aircraft, month and person")
    def prepare_logbook_reporting(data_path: str):

        query = (
            load_df_lazy(
                data_path,
                schema_overrides={
                    "aircraftregistration": pl.String,
                    "personID": pl.String,
                    "reportingdate": pl.String
                }
            )

            # Derive target fact attributes
            .with_columns(
                pl.col("aircraftregistration")
                .str.strip_chars()
                .alias("aircraftID"),

                pl.col("reportingdate")
                .str.to_date(strict=False)
                .dt.strftime("%Y-%m")
                .alias("monthID")
            )
        )

        df = query.collect(engine="streaming")

        # Validate required fact attributes
        invalid_mask = (
            pl.col("aircraftID").is_null()
            | (pl.col("aircraftID").str.len_chars() != 6)
            | pl.col("monthID").is_null()
            | pl.col("personID").is_null()
            | (pl.col("personID").str.strip_chars() == "")
            | (pl.col("personID").str.len_chars() > 6)
        ).fill_null(True)

        invalid_df = df.filter(invalid_mask)

        save_invalid_records(
            invalid_df,
            "invalid_logbook_reporting_keys.csv"
        )

        if invalid_df.height > 0:
            raise ValueError(
                "Invalid LogBookReporting source keys"
            )

        # Aggregate reports at the target fact grain
        query = (
            df.lazy()

            .group_by([
                "aircraftID",
                "monthID",
                "personID"
            ])

            .agg(
                pl.len().alias("counter")
            )

            .sort([
                "aircraftID",
                "monthID",
                "personID"
            ])
        )

        df_agg = query.collect(engine="streaming")

        # Validate target primary keys and counter
        invalid_facts = df_agg.filter(
            pl.struct([
                "aircraftID",
                "monthID",
                "personID"
            ]).is_duplicated()
            | (pl.col("counter") <= 0)
            | (pl.col("counter") > 99)
        )

        save_invalid_records(
            invalid_facts,
            "invalid_logbook_reporting_facts.csv"
        )

        if invalid_facts.height > 0:
            raise ValueError(
                "Invalid LogBookReporting fact records"
            )

        # Verify that aggregation preserves report counts
        total_reports = df_agg["counter"].sum()

        if total_reports != df.height:
            raise ValueError(
                "LogBookReporting aggregation changed report count"
            )

        logging.info(
            "LogBookReporting original reports: %s",
            df.height
        )

        logging.info(
            "LogBookReporting aggregated records: %s",
            df_agg.height
        )

        logging.info(
            "LogBookReporting total counter: %s",
            total_reports
        )

        logging.info(
            "LogBookReporting maximum counter: %s",
            df_agg["counter"].max()
        )

        return write_df(df_agg)
    @task(doc_md="Prepare and combine AMOS maintenance intervals")
    def prepare_maintenance_intervals(
        maintenance_path: str,
        interruption_path: str
    ):

        schema = {
            "maintenanceid": pl.Int64,
            "maintenance_key": pl.String,
            "aircraftregistration": pl.String,
            "airport": pl.String,
            "subsystem": pl.String,
            "kind": pl.String,
            "starttime": pl.String,
            "endtime": pl.String,
            "duration": pl.String,
            "br7_valid": pl.Boolean
        }

        # Load cleaned MaintenanceEvents
        maintenance_df = load_df(
            maintenance_path,
            schema_overrides=schema
        ).with_columns(
            pl.lit("ME").alias("source")
        )

        # Load cleaned OperationInterruption
        interruption_df = load_df(
            interruption_path,
            schema_overrides={
                **schema,
                "flightid": pl.String,
                "departure": pl.String,
                "delaycode": pl.String
            }
        ).with_columns(
            pl.lit("OI").alias("source")
        )

        # Combine both physical source tables
        df = pl.concat(
            [maintenance_df, interruption_df],
            how="diagonal"
        )

        # Standardize aircraft identifiers and timestamps
        df = df.with_columns(
            pl.col("aircraftregistration")
            .str.strip_chars()
            .alias("aircraftID"),

            pl.col("starttime")
            .str.to_datetime(strict=False),

            pl.col("endtime")
            .str.to_datetime(strict=False)
        )

        # Calculate elapsed duration in hours and days
        df = df.with_columns(
            (
                (pl.col("endtime") - pl.col("starttime"))
                .dt.total_microseconds()
                / 3_600_000_000
            ).alias("event_duration_hours"),

            (
                (pl.col("endtime") - pl.col("starttime"))
                .dt.total_microseconds()
                / 86_400_000_000
            ).alias("event_duration_days")
        )

        # Validate combined maintenance intervals
        invalid_mask = (
            pl.col("maintenance_key").is_null()
            | pl.col("maintenance_key").is_duplicated()
            | pl.col("aircraftID").is_null()
            | (pl.col("aircraftID").str.len_chars() != 6)
            | pl.col("starttime").is_null()
            | pl.col("endtime").is_null()
            | (pl.col("endtime") <= pl.col("starttime"))
        ).fill_null(True)

        invalid_df = df.filter(invalid_mask)

        save_invalid_records(
            invalid_df,
            "invalid_maintenance_intervals.csv"
        )

        if invalid_df.height > 0:
            raise ValueError(
                "Invalid combined maintenance intervals"
            )

        # Verify that combining preserves all records
        expected_count = (
            maintenance_df.height
            + interruption_df.height
        )

        if df.height != expected_count:
            raise ValueError(
                "Maintenance interval record count mismatch"
            )

        df = df.sort([
            "aircraftID",
            "starttime",
            "endtime"
        ])

        logging.info(
            "MaintenanceEvents records: %s",
            maintenance_df.height
        )

        logging.info(
            "OperationInterruption records: %s",
            interruption_df.height
        )

        logging.info(
            "Combined maintenance intervals: %s",
            df.height
        )

        logging.info(
            "Distinct maintenance keys: %s",
            df["maintenance_key"].n_unique()
        )

        logging.info(
            "Distinct aircraft: %s",
            df["aircraftID"].n_unique()
        )

        return write_df(df)
    @task(doc_md="Classify AMOS maintenance events")
    def classify_maintenance(data_path: str):

        df = load_df(
            data_path,
            schema_overrides={
                "aircraftID": pl.String,
                "maintenance_key": pl.String,
                "kind": pl.String,
                "source": pl.String,
                "delaycode": pl.String,
                "aims_delaycode": pl.String,
                "flightid": pl.String
            }
        )

        # Classify events according to maintenance kind
        df_checked = df.with_columns(

            pl.when(
                pl.col("kind").is_in([
                    "Maintenance",
                    "Revision"
                ])
            )
            .then(pl.lit("Scheduled"))

            .when(
                pl.col("kind") == "AircraftOnGround"
            )
            .then(pl.lit("Unscheduled"))

            .when(
                pl.col("kind").is_in([
                    "Delay",
                    "Safety"
                ])
            )
            .then(pl.lit("Interruption"))

            .otherwise(pl.lit(None, dtype=pl.String))

            .alias("maintenance_class")
        )

        # Validate maintenance classification
        invalid_df = df_checked.filter(
            pl.col("maintenance_class").is_null()
        )

        save_invalid_records(
            invalid_df,
            "invalid_maintenance_classification.csv"
        )

        if invalid_df.height > 0:
            raise ValueError(
                "Unexpected maintenance classification"
            )

        # Identify candidates for ADOSS and ADOSU
        df_checked = df_checked.with_columns(
            pl.col("maintenance_class")
            .is_in(["Scheduled", "Unscheduled"])
            .alias("ados_candidate")
        )

        # Identify source and event-kind discrepancies
        source_mismatches = df_checked.filter(
            (
                (pl.col("source") == "OI")
                & pl.col("ados_candidate")
            )
            |
            (
                (pl.col("source") == "ME")
                & (
                    pl.col("maintenance_class")
                    == "Interruption"
                )
            )
        )

        save_invalid_records(
            source_mismatches,
            "maintenance_source_kind_discrepancies.csv"
        )

        # Log classification results
        summary = (
            df_checked
            .group_by(["kind", "maintenance_class"])
            .len()
            .sort("kind")
        )

        for row in summary.iter_rows(named=True):
            logging.info(
                "Maintenance kind %s - %s: %s records",
                row["kind"],
                row["maintenance_class"],
                row["len"]
            )

        logging.info(
            "Scheduled maintenance records: %s",
            df_checked.filter(
                pl.col("maintenance_class") == "Scheduled"
            ).height
        )

        logging.info(
            "Unscheduled maintenance records: %s",
            df_checked.filter(
                pl.col("maintenance_class") == "Unscheduled"
            ).height
        )

        logging.info(
            "Operational interruption records: %s",
            df_checked.filter(
                pl.col("maintenance_class") == "Interruption"
            ).height
        )

        logging.info(
            "Source-kind discrepancies: %s",
            source_mismatches.height
        )

        logging.info(
            "Total ADOS candidate records: %s",
            df_checked.filter(
                pl.col("ados_candidate")
            ).height
        )

        if df_checked.height != df.height:
            raise ValueError(
                "Maintenance classification changed record count"
            )

        return write_df(df_checked)

    @task(doc_md="Merge overlapping AMOS maintenance intervals")
    def merge_maintenance_intervals(data_path: str):

        df = load_df(
            data_path,
            schema_overrides={
                "aircraftID": pl.String,
                "maintenance_class": pl.String,
                "ados_candidate": pl.Boolean,
                "starttime": pl.String,
                "endtime": pl.String
            }
        )

        # Keep only ADOS candidates
        df = df.filter(
            pl.col("ados_candidate")
        )

        # Parse timestamps and sort intervals
        df = df.select(
            "aircraftID",
            "maintenance_class",
            pl.col("starttime").str.to_datetime(
                time_unit="us", strict=False
            ),
            pl.col("endtime").str.to_datetime(
                time_unit="us", strict=False
            )
        ).sort([
            "aircraftID",
            "maintenance_class",
            "starttime",
            "endtime"
        ])

        # Defensive interval validation
        invalid_df = df.filter(
            pl.col("aircraftID").is_null()
            | pl.col("starttime").is_null()
            | pl.col("endtime").is_null()
            | (pl.col("endtime") <= pl.col("starttime"))
            | ~pl.col("maintenance_class")
                .is_in(["Scheduled", "Unscheduled"])
                .fill_null(False)
        )

        save_invalid_records(
            invalid_df,
            "invalid_intervals_before_merging.csv"
        )

        if invalid_df.height > 0:
            raise ValueError("Invalid maintenance intervals")

        merged_intervals = []

        # Process each aircraft and maintenance class separately
        for group in df.partition_by([
            "aircraftID",
            "maintenance_class"
        ]):

            rows = group.to_dicts()

            aircraft_id = rows[0]["aircraftID"]
            maintenance_class = rows[0]["maintenance_class"]

            current_start = rows[0]["starttime"]
            current_end = rows[0]["endtime"]
            event_count = 1

            for row in rows[1:]:

                start = row["starttime"]
                end = row["endtime"]

                # Merge overlapping or adjacent intervals
                if start <= current_end:

                    current_end = max(current_end, end)
                    event_count += 1

                else:

                    merged_intervals.append({
                        "aircraftID": aircraft_id,
                        "maintenance_class": maintenance_class,
                        "starttime": current_start,
                        "endtime": current_end,
                        "event_count": event_count
                    })

                    current_start = start
                    current_end = end
                    event_count = 1

            # Save the final interval of each group
            merged_intervals.append({
                "aircraftID": aircraft_id,
                "maintenance_class": maintenance_class,
                "starttime": current_start,
                "endtime": current_end,
                "event_count": event_count
            })

        merged_df = pl.DataFrame(
            merged_intervals,
            schema={
                "aircraftID": pl.String,
                "maintenance_class": pl.String,
                "starttime": pl.Datetime("us"),
                "endtime": pl.Datetime("us"),
                "event_count": pl.Int64
            }
        )

        # Calculate merged elapsed durations
        merged_df = merged_df.with_columns(
            (
                (pl.col("endtime") - pl.col("starttime"))
                .dt.total_microseconds()
                / 3_600_000_000
            ).alias("maintenance_hours")
        ).with_columns(
            (
                pl.col("maintenance_hours") / 24
            ).alias("maintenance_days")
        )

        # Verify that all original events were processed
        if merged_df["event_count"].sum() != df.height:
            raise ValueError(
                "Maintenance merging lost source events"
            )

        # Compare durations before and after merging
        original_hours = df.select(
            (
                (pl.col("endtime") - pl.col("starttime"))
                .dt.total_microseconds()
                / 3_600_000_000
            ).sum()
        ).item()

        merged_hours = merged_df["maintenance_hours"].sum()

        if merged_hours > original_hours + 0.000001:
            raise ValueError(
                "Maintenance merging increased total duration"
            )

        logging.info(
            "ADOS candidate intervals before merging: %s",
            df.height
        )

        logging.info(
            "Maintenance intervals after merging: %s",
            merged_df.height
        )

        logging.info(
            "Intervals consolidated: %s",
            df.height - merged_df.height
        )

        logging.info(
            "Maintenance hours before merging: %.6f",
            original_hours
        )

        logging.info(
            "Maintenance hours after merging: %.6f",
            merged_hours
        )

        logging.info(
            "Overlapping hours eliminated: %.6f",
            original_hours - merged_hours
        )

        return write_df(
            merged_df.sort([
                "aircraftID",
                "maintenance_class",
                "starttime"
            ])
        )
    @task(doc_md="Resolve scheduled and unscheduled maintenance overlaps")
    def resolve_maintenance_overlaps(data_path: str):

        from collections import defaultdict

        df = load_df(
            data_path,
            schema_overrides={
                "aircraftID": pl.String,
                "maintenance_class": pl.String,
                "starttime": pl.String,
                "endtime": pl.String
            }
        )

        df = df.with_columns(
            pl.col("starttime").str.to_datetime(
                time_unit="us"
            ),
            pl.col("endtime").str.to_datetime(
                time_unit="us"
            )
        )

        resolved_intervals = []
        overlapping_intervals = []

        # Process each aircraft separately
        for group in df.partition_by("aircraftID"):

            aircraft_id = group["aircraftID"][0]

            # Track scheduled and unscheduled boundaries
            boundaries = defaultdict(lambda: [0, 0])

            for row in group.iter_rows(named=True):

                category = (
                    0 if row["maintenance_class"] == "Scheduled"
                    else 1
                )

                boundaries[row["starttime"]][category] += 1
                boundaries[row["endtime"]][category] -= 1

            active = [0, 0]
            previous_time = None

            # Process boundaries in chronological order
            for current_time in sorted(boundaries):

                if (
                    previous_time is not None
                    and current_time > previous_time
                ):

                    scheduled_active = active[0] > 0
                    unscheduled_active = active[1] > 0

                    if scheduled_active or unscheduled_active:

                        # Scheduled maintenance has priority
                        maintenance_class = (
                            "Scheduled"
                            if scheduled_active
                            else "Unscheduled"
                        )

                        interval = {
                            "aircraftID": aircraft_id,
                            "maintenance_class": maintenance_class,
                            "starttime": previous_time,
                            "endtime": current_time
                        }

                        resolved_intervals.append(interval)

                        # Preserve overlapping periods for audit
                        if scheduled_active and unscheduled_active:
                            overlapping_intervals.append(
                                interval.copy()
                            )

                # Update active maintenance categories
                active[0] += boundaries[current_time][0]
                active[1] += boundaries[current_time][1]

                if active[0] < 0 or active[1] < 0:
                    raise ValueError(
                        "Invalid maintenance boundaries"
                    )

                previous_time = current_time

            if active != [0, 0]:
                raise ValueError(
                    "Unclosed maintenance intervals"
                )

        schema = {
            "aircraftID": pl.String,
            "maintenance_class": pl.String,
            "starttime": pl.Datetime("us"),
            "endtime": pl.Datetime("us")
        }

        resolved_df = pl.DataFrame(
            resolved_intervals,
            schema=schema
        )

        overlap_df = pl.DataFrame(
            overlapping_intervals,
            schema=schema
        )

        # Calculate elapsed duration
        def calculate_duration(intervals):

            return intervals.with_columns(
                (
                    (pl.col("endtime") - pl.col("starttime"))
                    .dt.total_microseconds()
                    / 3_600_000_000
                ).alias("maintenance_hours")
            ).with_columns(
                (
                    pl.col("maintenance_hours") / 24
                ).alias("maintenance_days")
            )

        resolved_df = calculate_duration(resolved_df)
        overlap_df = calculate_duration(overlap_df)

        # Save overlapping periods for offline analysis
        save_invalid_records(
            overlap_df,
            "scheduled_unscheduled_overlaps.csv"
        )

        original_hours = df["maintenance_hours"].sum()
        resolved_hours = resolved_df["maintenance_hours"].sum()
        overlap_hours = overlap_df["maintenance_hours"].sum()

        # Verify duration conservation
        if abs(
            original_hours - overlap_hours - resolved_hours
        ) > 0.00001:

            raise ValueError(
                "Maintenance overlap duration mismatch"
            )

        # Log results
        logging.info(
            "Maintenance hours before overlap resolution: %.6f",
            original_hours
        )

        logging.info(
            "Scheduled-unscheduled overlapping hours: %.6f",
            overlap_hours
        )

        logging.info(
            "Maintenance hours after overlap resolution: %.6f",
            resolved_hours
        )

        logging.info(
            "Scheduled maintenance hours: %.6f",
            resolved_df.filter(
                pl.col("maintenance_class") == "Scheduled"
            )["maintenance_hours"].sum()
        )

        logging.info(
            "Unscheduled maintenance hours: %.6f",
            resolved_df.filter(
                pl.col("maintenance_class") == "Unscheduled"
            )["maintenance_hours"].sum()
        )

        logging.info(
            "Resolved maintenance intervals: %s",
            resolved_df.height
        )

        return write_df(
            resolved_df.sort([
                "aircraftID",
                "starttime"
            ])
        )
    @task(doc_md="Reconcile AMOS maintenance with AIMS activities")
    def reconcile_maintenance_with_AIMS(
        maintenance_path: str,
        flights_path: str,
        slots_path: str
    ):

        from collections import defaultdict

        # Load resolved AMOS maintenance
        maintenance = load_df(
            maintenance_path,
            schema_overrides={
                "aircraftID": pl.String,
                "starttime": pl.String,
                "endtime": pl.String
            }
        ).with_columns(
            pl.col("starttime").str.to_datetime(
                time_unit="us"
            ),
            pl.col("endtime").str.to_datetime(
                time_unit="us"
            )
        )

        # Load actual AIMS flight activities
        flights = load_df(
            flights_path,
            schema_overrides={
                "aims_aircraft": pl.String,
                "aims_actualdeparture": pl.String,
                "aims_actualarrival": pl.String,
                "aims_cancelled": pl.Boolean
            }
        ).select(
            pl.col("aims_aircraft")
            .str.strip_chars().alias("aircraftID"),

            pl.col("aims_actualdeparture")
            .str.to_datetime(
                time_unit="us", strict=False
            ).alias("starttime"),

            pl.col("aims_actualarrival")
            .str.to_datetime(
                time_unit="us", strict=False
            ).alias("endtime"),

            pl.col("aims_cancelled"),
            pl.col("flightid")
        )

        # Keep valid, non-cancelled actual flights
        valid_flight = (
            (~pl.col("aims_cancelled"))
            & pl.col("aircraftID").is_not_null()
            & (pl.col("aircraftID").str.len_chars() == 6)
            & (pl.col("endtime") > pl.col("starttime"))
            & (
                pl.col("endtime") - pl.col("starttime")
                <= pl.duration(hours=24)
            )
        ).fill_null(False)

        invalid_flights = flights.filter(
            ~pl.col("aims_cancelled").fill_null(False)
            & ~valid_flight
        )

        save_invalid_records(
            invalid_flights,
            "reconciliation_invalid_flights.csv"
        )

        flights = flights.filter(valid_flight)

        # Load planned AIMS maintenance slots
        slots = load_df(
            slots_path,
            schema_overrides={
                "aircraftregistration": pl.String,
                "scheduleddeparture": pl.String,
                "scheduledarrival": pl.String
            }
        ).select(
            pl.col("aircraftregistration")
            .str.strip_chars().alias("aircraftID"),

            pl.col("scheduleddeparture")
            .str.to_datetime(
                time_unit="us", strict=False
            ).alias("starttime"),

            pl.col("scheduledarrival")
            .str.to_datetime(
                time_unit="us", strict=False
            ).alias("endtime")
        )

        valid_slot = (
            pl.col("aircraftID").is_not_null()
            & (pl.col("aircraftID").str.len_chars() == 6)
            & (pl.col("endtime") > pl.col("starttime"))
        ).fill_null(False)

        save_invalid_records(
            slots.filter(~valid_slot),
            "reconciliation_invalid_slots.csv"
        )

        slots = slots.filter(valid_slot)

        # Ensure timestamps have compatible data types
        for frame in [maintenance, flights, slots]:
            for column in ["starttime", "endtime"]:
                if frame.schema[column] != pl.Datetime("us"):
                    raise ValueError(
                        "Review timestamp types and timezones"
                    )

        # Boundary categories:
        # 0 = Scheduled AMOS maintenance
        # 1 = Unscheduled AMOS maintenance
        # 2 = Actual AIMS flight
        # 3 = Planned AIMS maintenance slot

        boundaries = defaultdict(
            lambda: defaultdict(lambda: [0, 0, 0, 0])
        )

        def add_interval(aircraft, start, end, category):

            boundaries[aircraft][start][category] += 1
            boundaries[aircraft][end][category] -= 1

        for row in maintenance.iter_rows(named=True):

            category = (
                0 if row["maintenance_class"] == "Scheduled"
                else 1
            )

            add_interval(
                row["aircraftID"],
                row["starttime"],
                row["endtime"],
                category
            )

        for row in flights.iter_rows(named=True):

            add_interval(
                row["aircraftID"],
                row["starttime"],
                row["endtime"],
                2
            )

        for row in slots.iter_rows(named=True):

            add_interval(
                row["aircraftID"],
                row["starttime"],
                row["endtime"],
                3
            )

        reconciled = []
        flight_conflicts = []
        planned_only = []

        matched_plan_hours = 0.0

        # Sweep through activities for each aircraft
        for aircraft, events in boundaries.items():

            active = [0, 0, 0, 0]
            previous = None

            for current in sorted(events):

                if previous is not None:

                    amos_active = (
                        active[0] > 0 or active[1] > 0
                    )

                    flight_active = active[2] > 0
                    planned_active = active[3] > 0

                    if amos_active:

                        interval = {
                            "aircraftID": aircraft,
                            "maintenance_class": (
                                "Scheduled"
                                if active[0] > 0
                                else "Unscheduled"
                            ),
                            "starttime": previous,
                            "endtime": current
                        }

                        if planned_active:
                            matched_plan_hours += (
                                current - previous
                            ).total_seconds() / 3600

                        # Actual flight takes priority
                        if flight_active:
                            flight_conflicts.append(interval)
                        else:
                            reconciled.append(interval)

                    elif planned_active:

                        planned_only.append({
                            "aircraftID": aircraft,
                            "maintenance_class": "PlannedOnly",
                            "starttime": previous,
                            "endtime": current
                        })

                for i in range(4):
                    active[i] += events[current][i]

                if min(active) < 0:
                    raise ValueError(
                        "Invalid activity boundaries"
                    )

                previous = current

            if active != [0, 0, 0, 0]:
                raise ValueError(
                    "Unclosed activity intervals"
                )

        # Convert output intervals into DataFrames
        schema = {
            "aircraftID": pl.String,
            "maintenance_class": pl.String,
            "starttime": pl.Datetime("us"),
            "endtime": pl.Datetime("us")
        }

        def build_df(rows):

            return pl.DataFrame(
                rows,
                schema=schema
            ).with_columns(
                (
                    (pl.col("endtime") - pl.col("starttime"))
                    .dt.total_microseconds()
                    / 3_600_000_000
                ).alias("maintenance_hours")
            ).with_columns(
                (
                    pl.col("maintenance_hours") / 24
                ).alias("maintenance_days")
            )

        result_df = build_df(reconciled)
        conflicts_df = build_df(flight_conflicts)
        planned_only_df = build_df(planned_only)

        # Preserve conflicting periods for offline analysis
        save_invalid_records(
            conflicts_df,
            "amos_aims_flight_conflicts.csv"
        )

        save_invalid_records(
            planned_only_df,
            "aims_planned_only_maintenance.csv"
        )

        # Verify duration conservation
        original_hours = maintenance["maintenance_hours"].sum()

        removed_hours = conflicts_df["maintenance_hours"].sum()

        final_hours = result_df["maintenance_hours"].sum()

        if abs(
            original_hours - removed_hours - final_hours
        ) > 0.00001:

            raise ValueError(
                "AIMS-AMOS reconciliation duration mismatch"
            )

        logging.info(
            "Valid actual AIMS flights: %s",
            flights.height
        )

        logging.info(
            "Valid AIMS maintenance slots: %s",
            slots.height
        )

        logging.info(
            "AMOS maintenance hours before reconciliation: %.6f",
            original_hours
        )

        logging.info(
            "AMOS-AIMS flight conflict hours: %.6f",
            removed_hours
        )

        logging.info(
            "AMOS hours overlapping AIMS maintenance slots: %.6f",
            matched_plan_hours
        )

        logging.info(
            "AIMS planned-only maintenance hours: %.6f",
            planned_only_df["maintenance_hours"].sum()
        )

        logging.info(
            "Maintenance hours after reconciliation: %.6f",
            final_hours
        )

        logging.info(
            "Reconciled maintenance intervals: %s",
            result_df.height
        )

        return write_df(
            result_df.sort([
                "aircraftID",
                "starttime"
            ])
        )
    @task(doc_md="Aggregate aircraft maintenance by calendar day")
    def aggregate_daily_maintenance(data_path: str):

        from collections import defaultdict
        from datetime import datetime, time

        df = load_df(
            data_path,
            schema_overrides={
                "aircraftID": pl.String,
                "maintenance_class": pl.String,
                "starttime": pl.String,
                "endtime": pl.String
            }
        )

        df = df.with_columns(
            pl.col("starttime").str.to_datetime(
                time_unit="us"
            ),
            pl.col("endtime").str.to_datetime(
                time_unit="us"
            )
        ).sort([
            "aircraftID",
            "starttime"
        ])

        # Number of microseconds in one day
        DAY_US = 86_400_000_000

        # Store scheduled and unscheduled durations
        daily = defaultdict(lambda: [0, 0])

        original_duration = [0, 0]

        previous_aircraft = None
        previous_end = None

        # Split each interval across calendar days
        for row in df.iter_rows(named=True):

            aircraft = row["aircraftID"]
            start = row["starttime"]
            end = row["endtime"]
            category = row["maintenance_class"]

            # Defensive interval validation
            if (
                aircraft is None
                or start is None
                or end is None
                or end <= start
                or category not in [
                    "Scheduled", "Unscheduled"
                ]
            ):
                raise ValueError(
                    "Invalid reconciled maintenance interval"
                )

            # Verify that intervals no longer overlap
            if (
                aircraft == previous_aircraft
                and start < previous_end
            ):
                raise ValueError(
                    "Unexpected overlapping maintenance intervals"
                )

            previous_aircraft = aircraft
            previous_end = end

            index = (
                0 if category == "Scheduled"
                else 1
            )

            original_duration[index] += (
                (end - start)
                // timedelta(microseconds=1)
            )

            current = start

            while current < end:

                # Identify the next midnight
                next_midnight = datetime.combine(
                    current.date() + timedelta(days=1),
                    time.min
                )

                # End of the current daily segment
                segment_end = min(
                    end,
                    next_midnight
                )

                # Calculate exact segment duration
                duration_us = (
                    (segment_end - current)
                    // timedelta(microseconds=1)
                )

                key = (
                    aircraft,
                    current.date()
                )

                daily[key][index] += duration_us

                current = segment_end

        # Convert daily totals into a DataFrame
        records = []

        for (aircraft, day), durations in daily.items():

            records.append({
                "aircraftID": aircraft,
                "timeID": day,
                "scheduled_us": durations[0],
                "unscheduled_us": durations[1]
            })

        daily_df = pl.DataFrame(
            records,
            schema={
                "aircraftID": pl.String,
                "timeID": pl.Date,
                "scheduled_us": pl.Int64,
                "unscheduled_us": pl.Int64
            }
        )

        # Validate maximum daily downtime
        invalid_df = daily_df.filter(
            (pl.col("scheduled_us") < 0)
            | (pl.col("unscheduled_us") < 0)
            | (
                pl.col("scheduled_us")
                + pl.col("unscheduled_us")
                > DAY_US
            )
            | pl.struct([
                "aircraftID",
                "timeID"
            ]).is_duplicated()
        )

        save_invalid_records(
            invalid_df,
            "invalid_daily_maintenance.csv"
        )

        if invalid_df.height > 0:
            raise ValueError(
                "Invalid daily aircraft downtime"
            )

        # Verify exact duration conservation
        scheduled_total = daily_df["scheduled_us"].sum()

        unscheduled_total = daily_df["unscheduled_us"].sum()

        if (
            scheduled_total != original_duration[0]
            or unscheduled_total != original_duration[1]
        ):
            raise ValueError(
                "Daily aggregation changed maintenance duration"
            )

        # Convert microseconds into aircraft-days
        result_df = daily_df.select(
            "aircraftID",
            "timeID",

            (
                pl.col("scheduled_us") / DAY_US
            ).alias("scheduledOutOfService"),

            (
                pl.col("unscheduled_us") / DAY_US
            ).alias("unScheduledOutOfService")
        ).sort([
            "aircraftID",
            "timeID"
        ])

        # Log aggregation results
        logging.info(
            "Reconciled maintenance intervals: %s",
            df.height
        )

        logging.info(
            "Daily maintenance records: %s",
            result_df.height
        )

        logging.info(
            "Total scheduled out-of-service days: %.6f",
            scheduled_total / DAY_US
        )

        logging.info(
            "Total unscheduled out-of-service days: %.6f",
            unscheduled_total / DAY_US
        )

        logging.info(
            "Total aircraft out-of-service days: %.6f",
            (scheduled_total + unscheduled_total) / DAY_US
        )

        logging.info(
            "Total aircraft out-of-service hours: %.6f",
            (scheduled_total + unscheduled_total)
            / 3_600_000_000
        )

        logging.info(
            "Maximum daily downtime: %.6f",
            result_df.select(
                (
                    pl.col("scheduledOutOfService")
                    + pl.col("unScheduledOutOfService")
                ).max()
            ).item() or 0
        )

        return write_df(result_df)
    # Workflow orchestration

    logbook_df = load_AMOS_logbook()

    maintenance_df = load_AMOS_maintenance()

    interruption_df = load_AMOS_interruption()
    logbook_br2 = clean_BR2(logbook_df)

    logbook_valid_dates = validate_reporting_dates(
        logbook_br2
    )

    logbook_br5 = validate_BR5(logbook_valid_dates)
    # BR6
    logbook_br6 = validate_BR6(logbook_br5)
    # External CSV integration
    personnel_lookup_df = load_personnel_lookup()

    enriched_logbook_df = join_personnel_lookup(
        logbook_br6,
        personnel_lookup_df
    )
    # Dimension transformation
    people_dimension_df = prepare_people_dimension(
        enriched_logbook_df
    )
    # Fact transformation
    logbook_reporting_df = prepare_logbook_reporting(
        enriched_logbook_df
    )
    # BR3
    maintenance_br3 = validate_BR3.override(
        task_id="validate_BR3_maintenance"
    )(maintenance_df, "ME")

    interruption_br3 = validate_BR3.override(
        task_id="validate_BR3_interruption"
    )(interruption_df, "OI")
    # BR7
    maintenance_br7 = validate_BR7.override(
        task_id="validate_BR7_maintenance"
    )(maintenance_br3, "ME")

    interruption_br7 = validate_BR7.override(
        task_id="validate_BR7_interruption"
    )(interruption_br3, "OI")
    # BR10
    maintenance_br10 = clean_BR10.override(
        task_id="clean_BR10_maintenance"
    )(maintenance_br7, "ME")

    interruption_br10 = clean_BR10.override(
        task_id="clean_BR10_interruption"
    )(interruption_br7, "OI")
    # BR8 and BR9 - AIMS integration
    aims_reference_df = load_AIMS_reference()

    interruption_br8_br9 = validate_BR8_BR9(
        interruption_br10,
        aims_reference_df
    )
    # Prepare maintenance intervals
    maintenance_intervals_df = prepare_maintenance_intervals(
        maintenance_br10,
        interruption_br8_br9
    )
    # Maintenance classification
    classified_maintenance_df = classify_maintenance(
        maintenance_intervals_df
    )
    # Merge overlapping maintenance intervals
    merged_maintenance_df = merge_maintenance_intervals(
        classified_maintenance_df
    )
    # Resolve scheduled-unscheduled overlaps
    resolved_maintenance_df = resolve_maintenance_overlaps(
        merged_maintenance_df
    )
    # Load cleaned AIMS checkpoints
    cleaned_aims_flights_df = load_cleaned_AIMS_flights()

    aims_maintenance_slots_df = load_AIMS_maintenance_slots()

    # Reconcile AMOS and AIMS activities
    reconciled_maintenance_df = reconcile_maintenance_with_AIMS(
        resolved_maintenance_df,
        cleaned_aims_flights_df,
        aims_maintenance_slots_df
    )
    # Daily maintenance aggregation
    daily_maintenance_df = aggregate_daily_maintenance(
        reconciled_maintenance_df
    )
etl_dag()
