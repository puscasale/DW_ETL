from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
import os
import logging
import polars as pl
import pendulum

from datetime import timedelta
from math import isclose
from pathlib import Path
from airflow.sdk import dag, task, get_current_context, Param


STAGING_AREA_PATH = os.environ.get(
    "STAGING_AREA_PATH", "./staging_area"
)

SOURCE_DATA_PATH = os.environ.get(
    "SOURCE_DATA_PATH", "./data_sources"
)

INVALID_RECORDS_PATH = os.environ.get(
    "INVALID_RECORDS_PATH", "./invalid_records"
)


# Input checkpoints for initial integration testing


FLIGHT_MEASURES = [
    "flightHours",
    "flightCycles",
    "delays",
    "delayedMinutes",
    "cancellations"
]

MAINTENANCE_MEASURES = [
    "scheduledOutOfService",
    "unScheduledOutOfService"
]

ALL_MEASURES = MAINTENANCE_MEASURES + FLIGHT_MEASURES

KEYS = ["aircraftID", "timeID"]


# Auxiliary functions

def load_df(data_path: str, schema_overrides=None):
    return pl.read_csv(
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


def write_df(df: pl.DataFrame, index=0):

    context = get_current_context()

    run_path = os.path.join(
        STAGING_AREA_PATH,
        context["dag"].dag_id,
        context["run_id"]
    )

    os.makedirs(run_path, exist_ok=True)

    path = os.path.join(
        run_path,
        f'{context["task"].task_id}_{index}.csv'
    )

    atomic_write_csv(df, path)

    logging.info("Checkpoint saved %s", path)

    return path


def save_invalid_records(df: pl.DataFrame, filename: str):

    context = get_current_context()

    run_path = os.path.join(
        INVALID_RECORDS_PATH,
        context["dag"].dag_id,
        context["run_id"]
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


# DAG definition

@dag(
    dag_id="ACME_DW_ETL",
    schedule=None,
    tags=["ETL"],
    doc_md="Final integration of ACME-Flying data warehouse",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    params={
        "refresh_existing": Param(
            False,
            type="boolean",
            description=(
                "Allow transactional replacement of "
                "existing warehouse records"
            )
        )
    },
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=30)
    }
)
def etl_dag():
    @task(doc_md="Load aircraft CSV source")
    def load_aircraft_csv(filename: str):

        data_path = os.path.join(
            SOURCE_DATA_PATH,
            filename
        )

        df = pl.read_csv(
            data_path,
            infer_schema=False
        )

        # Remove surrounding whitespace
        df = df.with_columns(
            pl.all().str.strip_chars()
        )

        # Convert empty strings into NULL
        df = df.with_columns(
            pl.all().replace("", None)
        )

        # Identify identical duplicates
        duplicates = df.filter(
            ~pl.struct(df.columns).is_first_distinct()
        )

        save_invalid_records(
            duplicates,
            f"duplicates_{filename}"
        )

        clean_df = df.unique(maintain_order=True)

        logging.info(
            "%s extracted records: %s",
            filename,
            df.height
        )

        logging.info(
            "%s identical duplicates: %s",
            filename,
            duplicates.height
        )

        logging.info(
            "%s retained records: %s",
            filename,
            clean_df.height
        )

        return write_df(clean_df)
    @task(doc_md="Combine aircraft manufacturer master data")
    def combine_manufacturer_masters(
        airbus_path: str,
        boeing_path: str
    ):

        schema = {
            "manufacturer_serial_number": pl.String,
            "aircraft_model": pl.String
        }

        airbus_df = load_df(
            airbus_path,
            schema_overrides=schema
        ).with_columns(
            pl.lit("Airbus").alias("manufacturer")
        )

        boeing_df = load_df(
            boeing_path,
            schema_overrides=schema
        ).with_columns(
            pl.lit("Boeing").alias("manufacturer")
        )

        df = pl.concat([
            airbus_df,
            boeing_df
        ])

        # Validate manufacturer master data
        invalid_df = df.filter(
            pl.col("manufacturer_serial_number").is_null()
            | pl.col("aircraft_model").is_null()
            | pl.struct([
                "manufacturer",
                "manufacturer_serial_number"
            ]).is_duplicated()
        )

        save_invalid_records(
            invalid_df,
            "invalid_manufacturer_master.csv"
        )

        if invalid_df.height > 0:
            raise ValueError(
                "Invalid aircraft manufacturer master data"
            )

        logging.info(
            "Airbus master records: %s",
            airbus_df.height
        )

        logging.info(
            "Boeing master records: %s",
            boeing_df.height
        )

        logging.info(
            "Combined manufacturer master records: %s",
            df.height
        )

        return write_df(df)
    @task(doc_md="Enrich aircraft lookup with manufacturer master data")
    def enrich_aircraft_lookup(
        lookup_path: str,
        master_path: str
    ):

        lookup = load_df(
            lookup_path,
            schema_overrides={
                "aircraft_reg_code": pl.String,
                "manufacturer_serial_number": pl.String,
                "aircraft_model": pl.String,
                "manufacturer": pl.String
            }
        )

        master = load_df(
            master_path,
            schema_overrides={
                "manufacturer_serial_number": pl.String,
                "aircraft_model": pl.String,
                "manufacturer": pl.String
            }
        ).rename({
            "aircraft_model": "master_model"
        })

        # Validate lookup identifiers
        invalid_keys = lookup.filter(
            pl.col("aircraft_reg_code").is_null()
            | (
                pl.col("aircraft_reg_code")
                .str.len_chars() != 6
            )
            | pl.col("aircraft_reg_code").is_duplicated()
            | pl.col("manufacturer_serial_number").is_null()
            | ~pl.col("manufacturer")
                .is_in(["Airbus", "Boeing"])
                .fill_null(False)
            | pl.struct([
                "manufacturer",
                "manufacturer_serial_number"
            ]).is_duplicated()
        )

        save_invalid_records(
            invalid_keys,
            "invalid_aircraft_lookup_keys.csv"
        )

        if invalid_keys.height > 0:
            raise ValueError(
                "Invalid aircraft lookup identifiers"
            )

        # Enrich using manufacturer and serial number
        joined_df = lookup.join(
            master,
            on=[
                "manufacturer",
                "manufacturer_serial_number"
            ],
            how="left",
            validate="1:1"
        )

        # Identify missing manufacturer matches
        missing_matches = joined_df.filter(
            pl.col("master_model").is_null()
        )

        save_invalid_records(
            missing_matches,
            "aircraft_missing_master_matches.csv"
        )

        # Identify conflicting aircraft models
        conflicts = joined_df.filter(
            pl.col("aircraft_model").is_not_null()
            & pl.col("master_model").is_not_null()
            & (
                pl.col("aircraft_model")
                != pl.col("master_model")
            )
        )

        save_invalid_records(
            conflicts,
            "aircraft_model_conflicts.csv"
        )

        if (
            missing_matches.height > 0
            or conflicts.height > 0
        ):
            raise ValueError(
                "Aircraft manufacturer information inconsistent"
            )

        # Count missing models that can be recovered
        recovered = joined_df.filter(
            pl.col("aircraft_model").is_null()
            & pl.col("master_model").is_not_null()
        ).height

        # Fill missing models from manufacturer master
        enriched_df = joined_df.with_columns(
            pl.coalesce([
                "aircraft_model",
                "master_model"
            ]).alias("aircraft_model")
        )

        if enriched_df.height != lookup.height:
            raise ValueError(
                "Aircraft lookup join changed record count"
            )

        logging.info(
            "Aircraft lookup original records: %s",
            lookup.height
        )

        logging.info(
            "Missing manufacturer matches: %s",
            missing_matches.height
        )

        logging.info(
            "Aircraft model conflicts: %s",
            conflicts.height
        )

        logging.info(
            "Aircraft models recovered: %s",
            recovered
        )

        logging.info(
            "Enriched aircraft records: %s",
            enriched_df.height
        )

        return write_df(enriched_df)
    @task(doc_md="Prepare AircraftDimension")
    def prepare_aircraft_dimension(data_path: str):

        df = load_df(
            data_path,
            schema_overrides={
                "aircraft_reg_code": pl.String,
                "aircraft_model": pl.String,
                "manufacturer": pl.String
            }
        ).select(
            pl.col("aircraft_reg_code").alias("ID"),
            pl.col("aircraft_model").alias("model"),
            pl.col("manufacturer")
        ).sort("ID")

        invalid_df = df.filter(
            pl.col("ID").is_null()
            | (pl.col("ID").str.len_chars() != 6)
            | pl.col("ID").is_duplicated()
            | pl.col("model").is_null()
            | (pl.col("model").str.len_chars() > 100)
            | pl.col("manufacturer").is_null()
            | (
                pl.col("manufacturer")
                .str.len_chars() > 100
            )
        ).fill_null(True) if False else df.filter(
            (
                pl.col("ID").is_null()
                | (pl.col("ID").str.len_chars() != 6)
                | pl.col("ID").is_duplicated()
                | pl.col("model").is_null()
                | (pl.col("model").str.len_chars() > 100)
                | pl.col("manufacturer").is_null()
                | (
                    pl.col("manufacturer")
                    .str.len_chars() > 100
                )
            ).fill_null(True)
        )

        save_invalid_records(
            invalid_df,
            "invalid_aircraft_dimension.csv"
        )

        if invalid_df.height > 0:
            raise ValueError(
                "Invalid AircraftDimension records"
            )

        logging.info(
            "AircraftDimension records: %s",
            df.height
        )

        logging.info(
            "Distinct aircraft models: %s",
            df["model"].n_unique()
        )

        logging.info(
            "Distinct manufacturers: %s",
            df["manufacturer"].n_unique()
        )

        logging.info(
            "Airbus aircraft: %s",
            df.filter(
                pl.col("manufacturer") == "Airbus"
            ).height
        )

        logging.info(
            "Boeing aircraft: %s",
            df.filter(
                pl.col("manufacturer") == "Boeing"
            ).height
        )

        return write_df(df)
    @task(doc_md="Integrate daily AIMS and AMOS measures")
    def prepare_aircraft_utilization(
        flights_path: str,
        maintenance_path: str
    ):

        # Load daily flight measures
        flights = load_df(
            flights_path,
            schema_overrides={
                "aircraftID": pl.String,
                "timeID": pl.String,
                "flightHours": pl.Float64,
                "flightCycles": pl.Int64,
                "delays": pl.Int64,
                "delayedMinutes": pl.Float64,
                "cancellations": pl.Int64
            }
        )

        # Load daily maintenance measures
        maintenance = load_df(
            maintenance_path,
            schema_overrides={
                "aircraftID": pl.String,
                "timeID": pl.String,
                "scheduledOutOfService": pl.Float64,
                "unScheduledOutOfService": pl.Float64
            }
        )

        # Standardize and validate both input datasets
        def validate_input(df, measures, source):

            df = df.select(KEYS + measures).with_columns(
                pl.col("aircraftID").str.strip_chars(),
                pl.col("timeID").str.to_date(strict=False)
            )

            invalid_mask = (
                pl.col("aircraftID").is_null()
                | (pl.col("aircraftID").str.len_chars() != 6)
                | pl.col("timeID").is_null()
                | pl.struct(KEYS).is_duplicated()
                | pl.any_horizontal([
                    pl.col(m).is_null()
                    | ~pl.col(m).is_finite()
                    | (pl.col(m) < 0)
                    for m in measures
                ])
            ).fill_null(True)

            invalid_df = df.filter(invalid_mask)

            save_invalid_records(
                invalid_df,
                f"invalid_daily_{source}.csv"
            )

            if invalid_df.height > 0:
                raise ValueError(
                    f"Invalid {source} daily records"
                )

            return df

        flights = validate_input(
            flights, FLIGHT_MEASURES, "AIMS"
        )

        maintenance = validate_input(
            maintenance, MAINTENANCE_MEASURES, "AMOS"
        )

        # Full outer join
        df = flights.join(
            maintenance,
            on=KEYS,
            how="full",
            coalesce=True,
            validate="1:1"
        )

        # Missing activity measures become zero
        df = df.with_columns(
            pl.col(ALL_MEASURES).fill_null(0)
        )

        # Match target column order
        df = df.select(
            KEYS + ALL_MEASURES
        ).sort(KEYS)

        # Validate integrated fact records
        invalid_facts = df.filter(
            pl.struct(KEYS).is_duplicated()
            | pl.col("aircraftID").is_null()
            | pl.col("timeID").is_null()
            | (
                pl.col("scheduledOutOfService")
                + pl.col("unScheduledOutOfService")
                > 1.000000001
            )
            | (pl.col("delays") > pl.col("flightCycles"))
        )

        save_invalid_records(
            invalid_facts,
            "invalid_aircraft_utilization.csv"
        )

        if invalid_facts.height > 0:
            raise ValueError(
                "Invalid AircraftUtilization records"
            )

        # Verify that all seven measures are preserved
        for source_df, measures in [
            (flights, FLIGHT_MEASURES),
            (maintenance, MAINTENANCE_MEASURES)
        ]:

            for measure in measures:

                original = source_df[measure].sum()
                integrated = df[measure].sum()

                if not isclose(
                    original,
                    integrated,
                    rel_tol=1e-12,
                    abs_tol=0.000001
                ):
                    raise ValueError(
                        f"Integration changed {measure}"
                    )

                logging.info(
                    "%s total preserved: %s",
                    measure,
                    integrated
                )

        # Calculate join coverage
        matched = (
            flights.height
            + maintenance.height
            - df.height
        )

        logging.info(
            "AIMS daily records: %s",
            flights.height
        )

        logging.info(
            "AMOS daily records: %s",
            maintenance.height
        )

        logging.info(
            "Matched aircraft-days: %s",
            matched
        )

        logging.info(
            "Flight-only aircraft-days: %s",
            flights.height - matched
        )

        logging.info(
            "Maintenance-only aircraft-days: %s",
            maintenance.height - matched
        )

        logging.info(
            "AircraftUtilization total records: %s",
            df.height
        )

        logging.info(
            "Distinct aircraft: %s",
            df["aircraftID"].n_unique()
        )

        logging.info(
            "First date: %s",
            df["timeID"].min()
        )

        logging.info(
            "Last date: %s",
            df["timeID"].max()
        )

        return write_df(df)
    @task(doc_md="Prepare Months dimension")
    def prepare_months(
        utilization_path: str,
        logbook_path: str
    ):

        utilization = load_df(
            utilization_path,
            schema_overrides={
                "timeID": pl.String
            }
        )

        logbook = load_df(
            logbook_path,
            schema_overrides={
                "monthID": pl.String
            }
        )

        # Extract dates from AircraftUtilization
        utilization_dates = utilization.select(
            pl.col("timeID")
            .str.to_date(strict=False)
            .alias("date")
        )

        # Convert logbook months into dates
        logbook_dates = logbook.select(
            (
                pl.col("monthID") + "-01"
            )
            .str.to_date(
                format="%Y-%m-%d",
                strict=False
            )
            .alias("date")
        )

        # Combine temporal information from both facts
        dates = pl.concat([
            utilization_dates,
            logbook_dates
        ])

        # Validate source dates
        invalid_dates = dates.filter(
            pl.col("date").is_null()
        )

        save_invalid_records(
            invalid_dates,
            "invalid_temporal_source_dates.csv"
        )

        if invalid_dates.height > 0:
            raise ValueError(
                "Invalid temporal source dates"
            )

        if dates.is_empty():
            raise ValueError(
                "No dates available to generate calendar"
            )

        # Determine calendar boundaries
        first_month = dates["date"].min().replace(day=1)

        last_month = dates["date"].max().replace(day=1)

        # Generate all months in the observed period
        calendar = pl.date_range(
            start=first_month,
            end=last_month,
            interval="1mo",
            eager=True
        )

        df = pl.DataFrame({
            "month_date": calendar
        }).select(
            pl.col("month_date")
            .dt.strftime("%Y-%m")
            .alias("ID"),

            pl.col("month_date")
            .dt.year()
            .alias("y")
        ).sort("ID")

        # Validate primary keys
        invalid_df = df.filter(
            pl.col("ID").is_null()
            | pl.col("ID").is_duplicated()
            | (pl.col("ID").str.len_chars() != 7)
            | pl.col("y").is_null()
        )

        save_invalid_records(
            invalid_df,
            "invalid_months_dimension.csv"
        )

        if invalid_df.height > 0:
            raise ValueError(
                "Invalid Months dimension records"
            )

        logging.info(
            "Months dimension records: %s",
            df.height
        )

        logging.info(
            "First month: %s",
            df["ID"].min()
        )

        logging.info(
            "Last month: %s",
            df["ID"].max()
        )

        logging.info(
            "Distinct years: %s",
            df["y"].n_unique()
        )

        return write_df(df)
    @task(doc_md="Prepare daily TemporalDimension")
    def prepare_temporal_dimension(months_path: str):

        from calendar import monthrange

        months = load_df(
            months_path,
            schema_overrides={
                "ID": pl.String,
                "y": pl.Int64
            }
        )

        month_dates = months.select(
            (pl.col("ID") + "-01")
            .str.to_date(
                format="%Y-%m-%d"
            )
            .alias("month_date")
        )

        # Determine the first calendar day
        first_day = month_dates["month_date"].min()

        # Determine the last calendar day
        last_month = month_dates["month_date"].max()

        last_day = last_month.replace(
            day=monthrange(
                last_month.year,
                last_month.month
            )[1]
        )

        # Generate a continuous daily calendar
        calendar = pl.date_range(
            start=first_day,
            end=last_day,
            interval="1d",
            eager=True
        )

        df = pl.DataFrame({
            "ID": calendar
        }).with_columns(
            pl.col("ID")
            .dt.strftime("%Y-%m")
            .alias("monthID")
        ).sort("ID")

        # Validate primary keys
        invalid_df = df.filter(
            pl.col("ID").is_null()
            | pl.col("ID").is_duplicated()
            | pl.col("monthID").is_null()
        )

        save_invalid_records(
            invalid_df,
            "invalid_temporal_dimension.csv"
        )

        if invalid_df.height > 0:
            raise ValueError(
                "Invalid TemporalDimension records"
            )

        # Validate foreign keys to Months
        missing_months = df.join(
            months.select(
                pl.col("ID").alias("monthID")
            ),
            on="monthID",
            how="anti"
        )

        save_invalid_records(
            missing_months,
            "temporal_missing_month_keys.csv"
        )

        if missing_months.height > 0:
            raise ValueError(
                "TemporalDimension references missing months"
            )

        # Validate continuous calendar coverage
        expected_days = (
            last_day - first_day
        ).days + 1

        if df.height != expected_days:
            raise ValueError(
                "Temporal calendar contains missing days"
            )

        logging.info(
            "TemporalDimension records: %s",
            df.height
        )

        logging.info(
            "First calendar day: %s",
            first_day
        )

        logging.info(
            "Last calendar day: %s",
            last_day
        )

        logging.info(
            "Missing month foreign keys: %s",
            missing_months.height
        )

        logging.info(
            "Expected calendar days: %s",
            expected_days
        )

        return write_df(df)
    @task(doc_md="Complete the observed operational calendar for each aircraft")
    def complete_aircraft_calendar(data_path: str):

        df = load_df(
            data_path,
            schema_overrides={
                "aircraftID": pl.String,
                "timeID": pl.String,
                "scheduledOutOfService": pl.Float64,
                "unScheduledOutOfService": pl.Float64,
                "flightHours": pl.Float64,
                "flightCycles": pl.Int64,
                "delays": pl.Int64,
                "delayedMinutes": pl.Float64,
                "cancellations": pl.Int64
            }
        ).with_columns(
            pl.col("timeID").str.to_date()
        )

        if df.is_empty():
            raise ValueError(
                "No aircraft activity records available"
            )

        # Determine observed operational boundaries
        # separately for each aircraft
        coverage = (
            df.group_by("aircraftID")
            .agg(
                pl.col("timeID").min().alias("first_day"),
                pl.col("timeID").max().alias("last_day"),
                pl.len().alias("observed_days")
            )
            .with_columns(
                (
                    (pl.col("last_day") - pl.col("first_day"))
                    .dt.total_days() + 1
                ).alias("calendar_days")
            )
            .with_columns(
                (
                    pl.col("calendar_days")
                    - pl.col("observed_days")
                ).alias("added_days")
            )
            .sort("aircraftID")
        )

        # Generate the complete calendar per aircraft
        calendar_df = coverage.select(
            "aircraftID",

            pl.date_ranges(
                pl.col("first_day"),
                pl.col("last_day"),
                interval="1d"
            ).alias("timeID")

        ).explode("timeID")

        # Join existing measures with the complete calendar
        result_df = calendar_df.join(
            df,
            on=KEYS,
            how="left",
            validate="1:1"
        )

        # Assign zero measures to newly generated days
        result_df = result_df.with_columns(
            pl.col(ALL_MEASURES).fill_null(0)
        ).select(
            KEYS + ALL_MEASURES
        ).sort(KEYS)

        # Validate completed aircraft-day records
        invalid_df = result_df.filter(
            pl.struct(KEYS).is_duplicated()
            | pl.col("aircraftID").is_null()
            | pl.col("timeID").is_null()
            | (
                pl.col("scheduledOutOfService")
                + pl.col("unScheduledOutOfService")
                > 1.000000001
            )
        )

        save_invalid_records(
            invalid_df,
            "invalid_completed_aircraft_calendar.csv"
        )

        if invalid_df.height > 0:
            raise ValueError(
                "Invalid completed aircraft calendar"
            )

        # Verify expected calendar coverage
        expected_days = coverage["calendar_days"].sum()

        if result_df.height != expected_days:
            raise ValueError(
                "Aircraft calendar record count mismatch"
            )

        # Verify that all seven measures are preserved
        for measure in ALL_MEASURES:

            original_total = df[measure].sum()

            completed_total = result_df[measure].sum()

            if not isclose(
                original_total,
                completed_total,
                rel_tol=1e-12,
                abs_tol=0.000001
            ):
                raise ValueError(
                    f"Calendar completion changed {measure}"
                )

            logging.info(
                "%s total preserved: %s",
                measure,
                completed_total
            )

        # Calculate aircraft-days in service for validation
        total_ados = (
            result_df["scheduledOutOfService"].sum()
            + result_df["unScheduledOutOfService"].sum()
        )

        total_adis = result_df.height - total_ados

        logging.info(
            "Original aircraft-day records: %s",
            df.height
        )

        logging.info(
            "Added zero-activity aircraft-days: %s",
            result_df.height - df.height
        )

        logging.info(
            "Completed aircraft-day records: %s",
            result_df.height
        )

        logging.info(
            "Total aircraft-days out of service: %.6f",
            total_ados
        )

        logging.info(
            "Estimated aircraft-days in service: %.6f",
            total_adis
        )

        # Log the operational period of each aircraft
        for row in coverage.iter_rows(named=True):

            logging.info(
                "Aircraft %s: %s to %s, observed=%s, added=%s",
                row["aircraftID"],
                row["first_day"],
                row["last_day"],
                row["observed_days"],
                row["added_days"]
            )

        # Save operational coverage as a separate checkpoint
        write_df(coverage, index=1)

        return write_df(result_df)
    @task(doc_md="Validate data warehouse primary and foreign keys")
    def validate_warehouse_keys(
        aircraft_path: str,
        people_path: str,
        months_path: str,
        temporal_path: str,
        utilization_path: str,
        logbook_path: str
    ):

        # Load all six target datasets
        aircraft = load_df(
            aircraft_path,
            schema_overrides={"ID": pl.String}
        )

        people = load_df(
            people_path,
            schema_overrides={"ID": pl.String}
        )

        months = load_df(
            months_path,
            schema_overrides={"ID": pl.String}
        )

        temporal = load_df(
            temporal_path,
            schema_overrides={
                "ID": pl.String,
                "monthID": pl.String
            }
        ).with_columns(
            pl.col("ID").str.to_date()
        )

        utilization = load_df(
            utilization_path,
            schema_overrides={
                "aircraftID": pl.String,
                "timeID": pl.String
            }
        ).with_columns(
            pl.col("timeID").str.to_date()
        )

        logbook = load_df(
            logbook_path,
            schema_overrides={
                "aircraftID": pl.String,
                "monthID": pl.String,
                "personID": pl.String
            }
        )

        # Reusable primary key validation
        def validate_primary_key(df, keys, table):

            invalid_df = df.filter(
                pl.any_horizontal([
                    pl.col(key).is_null()
                    for key in keys
                ])
                | pl.struct(keys).is_duplicated()
            )

            save_invalid_records(
                invalid_df,
                f"invalid_pk_{table}.csv"
            )

            logging.info(
                "%s primary key violations: %s",
                table,
                invalid_df.height
            )

            return invalid_df.height

        # Reusable foreign key validation
        def validate_foreign_key(
            child,
            parent,
            foreign_key,
            parent_key,
            name
        ):

            missing_df = child.join(
                parent.select(
                    pl.col(parent_key).alias(foreign_key)
                ).unique(),
                on=foreign_key,
                how="anti"
            )

            save_invalid_records(
                missing_df,
                f"invalid_fk_{name}.csv"
            )

            logging.info(
                "%s foreign key violations: %s",
                name,
                missing_df.height
            )

            return missing_df.height

        # Validate all six primary keys
        pk_violations = 0

        pk_violations += validate_primary_key(
            aircraft, ["ID"], "AircraftDimension"
        )

        pk_violations += validate_primary_key(
            people, ["ID"], "PeopleDimension"
        )

        pk_violations += validate_primary_key(
            months, ["ID"], "Months"
        )

        pk_violations += validate_primary_key(
            temporal, ["ID"], "TemporalDimension"
        )

        pk_violations += validate_primary_key(
            utilization,
            ["aircraftID", "timeID"],
            "AircraftUtilization"
        )

        pk_violations += validate_primary_key(
            logbook,
            ["aircraftID", "monthID", "personID"],
            "LogBookReporting"
        )

        # Validate all six foreign keys
        fk_violations = 0

        fk_violations += validate_foreign_key(
            temporal,
            months,
            "monthID",
            "ID",
            "TemporalDimension_Months"
        )

        fk_violations += validate_foreign_key(
            utilization,
            aircraft,
            "aircraftID",
            "ID",
            "AircraftUtilization_Aircraft"
        )

        fk_violations += validate_foreign_key(
            utilization,
            temporal,
            "timeID",
            "ID",
            "AircraftUtilization_Temporal"
        )

        fk_violations += validate_foreign_key(
            logbook,
            aircraft,
            "aircraftID",
            "ID",
            "LogBookReporting_Aircraft"
        )

        fk_violations += validate_foreign_key(
            logbook,
            months,
            "monthID",
            "ID",
            "LogBookReporting_Months"
        )

        fk_violations += validate_foreign_key(
            logbook,
            people,
            "personID",
            "ID",
            "LogBookReporting_People"
        )

        # Stop the workflow if any violations exist
        logging.info(
            "Total primary key violations: %s",
            pk_violations
        )

        logging.info(
            "Total foreign key violations: %s",
            fk_violations
        )

        if pk_violations > 0 or fk_violations > 0:
            raise ValueError(
                "Data warehouse referential integrity validation failed"
            )

        # Log final dataset sizes
        logging.info(
            "AircraftDimension records: %s",
            aircraft.height
        )

        logging.info(
            "PeopleDimension records: %s",
            people.height
        )

        logging.info(
            "Months records: %s",
            months.height
        )

        logging.info(
            "TemporalDimension records: %s",
            temporal.height
        )

        logging.info(
            "AircraftUtilization records: %s",
            utilization.height
        )

        logging.info(
            "LogBookReporting records: %s",
            logbook.height
        )

        logging.info(
            "LogBookReporting total reports: %s",
            logbook["counter"].sum()
        )

        logging.info(
            "All primary and foreign key checks passed"
        )

        # Return validated checkpoint locations
        return {
            "AircraftDimension": aircraft_path,
            "PeopleDimension": people_path,
            "Months": months_path,
            "TemporalDimension": temporal_path,
            "AircraftUtilization": utilization_path,
            "LogBookReporting": logbook_path
        }
    @task(
        doc_md="Load validated warehouse datasets into Oracle",
        retries=0
    )
    def load_warehouse_to_oracle(validated_paths: dict):

        import csv
        from datetime import datetime
        from decimal import Decimal, ROUND_HALF_UP
        from airflow.providers.oracle.hooks.oracle import OracleHook

        BATCH_SIZE = 5000
        # Require explicit permission to refresh
        context = get_current_context()

        refresh_existing = (
            context["params"].get(
                "refresh_existing", False
            ) is True
        )

        logging.info(
            "Existing warehouse refresh permitted: %s",
            refresh_existing
        )

        # Loading order and target column definitions
        tables = {
            "Months": [
                "ID", "y"
            ],

            "TemporalDimension": [
                "ID", "monthID"
            ],

            "AircraftDimension": [
                "ID", "model", "manufacturer"
            ],

            "PeopleDimension": [
                "ID", "airport", "role"
            ],

            "AircraftUtilization": [
                "aircraftID",
                "timeID",
                "scheduledOutOfService",
                "unScheduledOutOfService",
                "flightHours",
                "flightCycles",
                "delays",
                "delayedMinutes",
                "cancellations"
            ],

            "LogBookReporting": [
                "aircraftID",
                "monthID",
                "personID",
                "counter"
            ]
        }

        # Original Oracle numerical precision
        numeric_columns = {
            "Months": {
                "y": 4
            },
            "AircraftUtilization": {
                "scheduledOutOfService": 2,
                "unScheduledOutOfService": 2,
                "flightHours": 2,
                "flightCycles": 2,
                "delays": 2,
                "delayedMinutes": 3,
                "cancellations": 2
            },
            "LogBookReporting": {
                "counter": 2
            }
        }

        date_columns = {
            "TemporalDimension": ["ID"],
            "AircraftUtilization": ["timeID"]
        }

        continuous_columns = {
            "scheduledOutOfService",
            "unScheduledOutOfService",
            "flightHours",
            "delayedMinutes"
        }

        from copy import copy

        class WarehouseOracleHook(OracleHook):

            @classmethod
            def get_connection(cls, conn_id):

                config = copy(
                    super().get_connection(conn_id)
                )

                if not config.extra_dejson.get("service_name"):
                    raise ValueError("Missing Oracle service name")

                config.schema = None

                return config

        hook = WarehouseOracleHook(
            oracle_conn_id="ORABD"
        )

        loaded_counts = {}

        with hook.get_conn() as conn:

            conn.autocommit = False

            try:

                with conn.cursor() as cursor:

                    # Validate the target Oracle session
                    cursor.execute("""
                        SELECT USER,
                               SYS_CONTEXT('USERENV', 'CURRENT_SCHEMA'),
                               SYS_CONTEXT('USERENV', 'SERVICE_NAME')
                        FROM dual
                    """)

                    user, schema, service = cursor.fetchone()

                    expected_user = hook.get_connection(
                        "ORABD"
                    ).login.upper()

                    if (
                        user != expected_user
                        or schema != expected_user
                        or service.lower() != "orabd"
                    ):
                        raise ValueError(
                            "Unexpected Oracle destination"
                        )

                    logging.info(
                        "Oracle target schema verified: %s",
                        schema
                    )


                    # Prevent concurrent changes during loading
                    cursor.execute(
                        "LOCK TABLE "
                        + ", ".join(tables)
                        + " IN EXCLUSIVE MODE NOWAIT"
                    )

                    # Protect existing warehouse records
                    # Inspect existing warehouse records
                    existing_counts = {}

                    for table in tables:

                        cursor.execute(
                            f"SELECT COUNT(*) FROM {table}"
                        )

                        count = cursor.fetchone()[0]

                        existing_counts[table] = count

                        logging.info(
                            "%s existing records: %s",
                            table,
                            count
                        )

                    total_existing = sum(
                        existing_counts.values()
                    )

                    logging.info(
                        "Total existing warehouse records: %s",
                        total_existing
                    )

                    # Protect existing data unless refresh
                    # has been explicitly authorized
                    if total_existing > 0:

                        if not refresh_existing:

                            raise ValueError(
                                "Warehouse already contains data. "
                                "Set refresh_existing=True "
                                "to authorize a full refresh."
                            )

                        logging.info(
                            "Starting transactional full refresh"
                        )

                        # Delete in reverse dependency order
                        for table in reversed(list(tables)):

                            cursor.execute(
                                f"DELETE FROM {table}"
                            )

                            deleted_count = cursor.rowcount

                            if deleted_count != existing_counts[table]:

                                raise ValueError(
                                    f"Deletion count mismatch: {table}"
                                )

                            logging.info(
                                "%s records deleted: %s",
                                table,
                                deleted_count
                            )

                        logging.info(
                            "Total previous records deleted: %s",
                            total_existing
                        )

                    else:

                        logging.info(
                            "Empty warehouse detected. "
                            "Performing initial load."
                        )

                    # Load dimensions followed by facts
                    for table, columns in tables.items():

                        data_path = validated_paths[table]

                        numeric = numeric_columns.get(
                            table, {}
                        )

                        dates = date_columns.get(
                            table, []
                        )

                        original_totals = {
                            col: Decimal("0")
                            for col in numeric
                        }

                        expected_totals = {
                            col: Decimal("0")
                            for col in numeric
                        }

                        placeholders = ", ".join(
                            f":{i + 1}"
                            for i in range(len(columns))
                        )

                        sql = (
                            f"INSERT INTO {table} "
                            f"({', '.join(columns)}) "
                            f"VALUES ({placeholders})"
                        )

                        batch = []
                        source_count = 0

                        logging.info(
                            "Loading table %s from %s",
                            table,
                            data_path
                        )

                        with open(
                            data_path,
                            newline="",
                            encoding="utf-8"
                        ) as file:

                            reader = csv.DictReader(file)

                            if not set(columns).issubset(
                                reader.fieldnames or []
                            ):
                                raise ValueError(
                                    f"Missing columns in {table}"
                                )

                            for row in reader:

                                values = []

                                for col in columns:

                                    value = row[col]

                                    # Convert numerical attributes
                                    if col in numeric:

                                        number = Decimal(value)

                                        if (
                                            not number.is_finite()
                                            or number < 0
                                        ):
                                            raise ValueError(
                                                f"Invalid {table}.{col}"
                                            )

                                        rounded = number.quantize(
                                            Decimal("1"),
                                            rounding=ROUND_HALF_UP
                                        )

                                        # Integer measures must
                                        # already contain integers
                                        if (
                                            col not in continuous_columns
                                            and number != rounded
                                        ):
                                            raise ValueError(
                                                f"Fractional integer "
                                                f"measure {table}.{col}"
                                            )

                                        # Check target precision
                                        if abs(rounded) >= (
                                            10 ** numeric[col]
                                        ):
                                            raise ValueError(
                                                f"Oracle precision "
                                                f"overflow: {table}.{col}"
                                            )

                                        original_totals[col] += number

                                        expected_totals[col] += rounded

                                        # Preserve original value
                                        # and let Oracle round it
                                        values.append(number)

                                    # Convert Oracle DATE values
                                    elif col in dates:

                                        values.append(
                                            datetime.strptime(
                                                value,
                                                "%Y-%m-%d"
                                            )
                                        )

                                    # Preserve string identifiers
                                    else:

                                        values.append(
                                            value if value != ""
                                            else None
                                        )

                                batch.append(tuple(values))

                                source_count += 1

                                # Insert a complete batch
                                if len(batch) >= BATCH_SIZE:

                                    cursor.executemany(
                                        sql, batch
                                    )

                                    batch.clear()

                            # Insert remaining records
                            if batch:

                                cursor.executemany(
                                    sql, batch
                                )

                        if source_count == 0:
                            raise ValueError(
                                f"Empty source dataset: {table}"
                            )

                        # Verify loaded record count
                        cursor.execute(
                            f"SELECT COUNT(*) FROM {table}"
                        )

                        loaded_count = cursor.fetchone()[0]

                        if loaded_count != source_count:
                            raise ValueError(
                                f"Record count mismatch: {table}"
                            )

                        loaded_counts[table] = loaded_count

                        logging.info(
                            "%s records loaded and verified: %s",
                            table,
                            loaded_count
                        )

                        # Verify numerical totals
                        if numeric:

                            sum_columns = ", ".join(
                                f"SUM({col})"
                                for col in numeric
                            )

                            cursor.execute(
                                f"SELECT {sum_columns} "
                                f"FROM {table}"
                            )

                            oracle_totals = cursor.fetchone()

                            for col, actual in zip(
                                numeric,
                                oracle_totals
                            ):

                                actual = Decimal(str(actual))

                                expected = expected_totals[col]

                                if actual != expected:
                                    raise ValueError(
                                        f"Unexpected numerical "
                                        f"difference: {table}.{col}"
                                    )

                                logging.info(
                                    "%s.%s: original=%s, "
                                    "expected=%s, Oracle=%s, "
                                    "rounding difference=%s",
                                    table,
                                    col,
                                    original_totals[col],
                                    expected,
                                    actual,
                                    actual - original_totals[col]
                                )

                    logging.info(
                        "All six tables successfully validated"
                    )

                # Commit only after every check has passed
                conn.commit()

                logging.info(
                    "Oracle transaction committed successfully"
                )

            except Exception:
                logging.exception("Oracle loading failed")

                try:
                    conn.rollback()
                    logging.info("Oracle transaction rolled back")

                except Exception:
                    logging.exception("Oracle rollback failed")

                raise

        logging.info(
            "Total warehouse records loaded: %s",
            sum(loaded_counts.values())
        )

        return loaded_counts
    @task(
        doc_md="Resolve checkpoints from triggered source DAGs",
        multiple_outputs=True
    )
    def resolve_source_checkpoints():

        context = get_current_context()

        parent_run_id = context["run_id"]

        child_run_id = f"dw__{parent_run_id}"

        aims_run_path = (
            Path(STAGING_AREA_PATH)
            / "ACME_AIMS_ETL"
            / child_run_id
        )

        amos_run_path = (
            Path(STAGING_AREA_PATH)
            / "ACME_AMOS_ETL"
            / child_run_id
        )

        paths = {
            "flights": aims_run_path
            / "aggregate_flight_measures_0.csv",

            "maintenance": amos_run_path
            / "aggregate_daily_maintenance_0.csv",

            "logbook": amos_run_path
            / "prepare_logbook_reporting_0.csv",

            "people": amos_run_path
            / "prepare_people_dimension_0.csv"
        }

        # Verify that all required checkpoints exist
        missing = []

        for name, path in paths.items():

            if not path.is_file() or path.stat().st_size == 0:

                missing.append(str(path))

            else:

                logging.info(
                    "Resolved %s checkpoint: %s",
                    name,
                    path
                )

        if missing:

            raise FileNotFoundError(
                "Missing or empty source checkpoints: "
                + ", ".join(missing)
            )

        logging.info(
            "Parent run ID: %s",
            parent_run_id
        )

        logging.info(
            "Child run ID: %s",
            child_run_id
        )

        logging.info(
            "All four source checkpoints verified"
        )

        return {
            name: str(path)
            for name, path in paths.items()
        }
    # Workflow orchestration
    # Workflow orchestration

    # Automatically trigger the AIMS workflow
    trigger_aims = TriggerDagRunOperator(
        task_id="trigger_aims_etl",
        trigger_dag_id="ACME_AIMS_ETL",
        trigger_run_id="dw__{{ run_id }}",
        wait_for_completion=True,
        poke_interval=10,
        allowed_states=["success"],
        failed_states=["failed"],
        reset_dag_run=False,
        deferrable=True,
        retries=0
    )

    # Automatically trigger the AMOS workflow
    trigger_amos = TriggerDagRunOperator(
        task_id="trigger_amos_etl",
        trigger_dag_id="ACME_AMOS_ETL",
        trigger_run_id="dw__{{ run_id }}",
        conf={
            "aims_run_id": "dw__{{ run_id }}"
        },
        wait_for_completion=True,
        poke_interval=10,
        allowed_states=["success"],
        failed_states=["failed"],
        reset_dag_run=False,
        deferrable=True,
        retries=0
    )

    # Resolve source checkpoints
    source_paths = resolve_source_checkpoints()

    # Run AIMS before AMOS and wait for both workflows
    trigger_aims >> trigger_amos >> source_paths

    # Integrate daily flight and maintenance measures
    aircraft_utilization_df = prepare_aircraft_utilization(
        source_paths["flights"],
        source_paths["maintenance"]
    )

    # Complete operational calendar
    complete_utilization_df = complete_aircraft_calendar(
        aircraft_utilization_df
    )

    # Aircraft CSV extraction
    aircraft_lookup_df = load_aircraft_csv.override(
        task_id="load_aircraft_lookup"
    )("aircraft-manufaturerinfo-lookup.csv")

    airbus_df = load_aircraft_csv.override(
        task_id="load_airbus_master"
    )("aircraft_airbus_master.csv")

    boeing_df = load_aircraft_csv.override(
        task_id="load_boeing_master"
    )("aircraft_boeing_master.csv")

    # Combine manufacturer master data
    manufacturer_master_df = combine_manufacturer_masters(
        airbus_df,
        boeing_df
    )

    # Enrich aircraft lookup
    enriched_aircraft_df = enrich_aircraft_lookup(
        aircraft_lookup_df,
        manufacturer_master_df
    )

    # Prepare AircraftDimension
    aircraft_dimension_df = prepare_aircraft_dimension(
        enriched_aircraft_df
    )

    # Prepare temporal dimensions
    months_dimension_df = prepare_months(
        complete_utilization_df,
        source_paths["logbook"]
    )

    temporal_dimension_df = prepare_temporal_dimension(
        months_dimension_df
    )

    # Validate warehouse referential integrity
    validated_warehouse = validate_warehouse_keys(
        aircraft_dimension_df,
        source_paths["people"],
        months_dimension_df,
        temporal_dimension_df,
        complete_utilization_df,
        source_paths["logbook"]
    )

    # Load or refresh validated warehouse datasets
    loaded_warehouse = load_warehouse_to_oracle(
        validated_warehouse
    )


etl_dag()
