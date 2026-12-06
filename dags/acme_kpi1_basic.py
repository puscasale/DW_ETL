
import polars as pl
import pendulum
from airflow.sdk import dag, task
import os

# Auxiliary functions

SATGING_AREA_PATH = os.environ.get("STAGING_AREA_PATH", "./staging_area")
SOURCE_DATA_PATH = os.environ.get("SOURCE_DATA_PATH", "./data_sources")


def load_df(data_path: str) -> pl.DataFrame:
    return pl.read_csv(data_path)


def write_df(data_frame: pl.DataFrame, index=0) -> str:
    from airflow.sdk import get_current_context

    context = get_current_context()
    task_id = context["task"].task_id
    data_path = f"{SATGING_AREA_PATH}/{task_id}_{index}.csv"
    data_frame.write_csv(data_path)
    return data_path


# DAG definition

@dag(
    dag_id="ACME_KPI1_basic",
    schedule=None,
    tags=["ETL"],
    doc_md="ETL workflow for KPI1 computation",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
)
def etl_dag():

    @task(doc_md="Load data from AIMS database")
    def load_AIMS():
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        hook = PostgresHook(postgres_conn_id="AIMS")

        sql = """SELECT aircraftRegistration, actualArrival, actualDeparture,
        passengers, extract(year from actualDeparture) as year
        FROM Flights
        WHERE cancelled = false"""

        with hook.get_conn() as conn:
            df = pl.read_database(query=sql, connection=conn)
            out_path = write_df(df)

        return out_path

    @task(doc_md="Load a CSV file into a Polars DataFrame and persist it to the pipeline's storage")
    def loadCSV(path: str):
        df = pl.read_csv(path)
        out_path = write_df(df)
        return out_path

    @task(doc_md="Compute flight hours metric for all instances")
    def compute_FH(aims_path: str):
        df = load_df(aims_path)

        dfExtended = df.with_columns(
            pl.col("actualarrival").str.to_datetime(),
            pl.col("actualdeparture").str.to_datetime()
        ).with_columns(
            flightHours=(
                (pl.col("actualarrival") - pl.col("actualdeparture"))
                .dt.total_seconds() / 3600
            )
        )

        out_path = write_df(dfExtended)
        return out_path

    @task(doc_md="Get flights with more than 50 passengers")
    def filter_passengers(data_path: str):
        df = load_df(data_path)
        df_filtered = df.filter(pl.col("passengers") > 50)
        out_path = write_df(df_filtered)
        return out_path

    @task(doc_md="Join two data sources")
    def join(data1: str, data2: str, column1: str, column2: str, how="left"):
        df1 = load_df(data1)
        df2 = load_df(data2)

        df_merged = df1.join(
            df2,
            how=how,
            left_on=column1,
            right_on=column2,
            suffix="_joined"
        )

        out_path = write_df(df_merged)
        return out_path

    @task(doc_md="Compute the total number of flight hours of an aircraft from the point of view of the aircraft model and year of the flight with number of passengers greater than 50")
    def aggregate(data_path: str):
        df = load_df(data_path)

        df_agg = df.group_by("year", "aircraft_model").agg(
            pl.col("flightHours").sum().alias("totalFH")
        )

        out_path = write_df(df_agg)
        return out_path

    @task(doc_md="Write results to Oracle database")
    def write_to_oracle(data_path: str):
        from airflow.providers.oracle.hooks.oracle import OracleHook
        import oracledb

        hook = OracleHook(oracle_conn_id="ORABD")
        df = load_df(data_path)

        # Prepare data for Oracle
        rows = df.select(
            ["year", "aircraft_model", "totalFH"]
        ).rows()

        with hook.get_conn() as conn:
            try:
                with conn.cursor() as cursor:

                    # Create table if it doesn't exist
                    try:
                        cursor.execute("""
                            CREATE TABLE KPI1 (
                                year NUMBER,
                                model VARCHAR2(100),
                                fh NUMBER,
                                CONSTRAINT pk_kpi1 PRIMARY KEY (year, model)
                            )
                        """)

                    except oracledb.DatabaseError as e:
                        if e.args[0].code != 955:
                            raise

                    # Insert DataFrame rows
                    cursor.executemany("""
                        INSERT INTO KPI1 (year, model, fh)
                        VALUES (:1, :2, :3)
                    """, rows)

                conn.commit()

            except Exception:
                conn.rollback()
                raise

    # Extract data from the source systems
    aimsdf = load_AIMS()
    lookupdf = loadCSV(
        f'{SOURCE_DATA_PATH}/aircraft-manufaturerinfo-lookup.csv'
    )

    # Transform the flight data
    derivedAims = compute_FH(aimsdf)
    filteredAims = filter_passengers(derivedAims)

    # Join the flight data with the aircraft lookup table
    mergeddf = join(
        filteredAims,
        lookupdf,
        "aircraftregistration",
        "aircraft_reg_code",
    )

    # Aggregate the results for KPI 1
    aggdf = aggregate(mergeddf)

    # Load the results into the output data warehouse
    write_to_oracle(aggdf)


etl_dag()
