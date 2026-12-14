import polars as pl
import psycopg
import os

AMOS_DSN = os.environ["AMOS_DSN"]
AIMS_DSN = os.environ["AIMS_DSN"]

with psycopg.connect(AMOS_DSN) as conn:
  amos_df = pl.read_database(
      """
        SELECT
            maintenanceid,
            TRIM(flightid::text) AS flightid,
            departure,
            NULLIF(TRIM(delaycode::text), '') AS amos_delaycode,
            kind::text AS kind
        FROM operationinterruption
        """,
      conn,
      infer_schema_length=None,
  )

with psycopg.connect(AIMS_DSN) as conn:
  aims_df = pl.read_database(
      """
        SELECT
            TRIM(flightid::text) AS flightid,
            NULLIF(TRIM(delaycode::text), '') AS aims_delaycode,
            cancelled
        FROM flights
        """,
      conn,
      infer_schema_length=None,
  )

joined = amos_df.join(aims_df, on="flightid", how="left")

summary = joined.select([
    pl.len().alias("total_oi_rows"),
    pl.col("cancelled").is_not_null().sum().alias("found_in_aims"),
    (pl.col("cancelled").is_not_null() & pl.col("aims_delaycode").is_not_null())
    .sum()
    .alias("found_and_delayed_in_aims"),
    (
        pl.col("cancelled").is_not_null()
        & pl.col("aims_delaycode").is_not_null()
        & (pl.col("amos_delaycode") == pl.col("aims_delaycode"))
    )
    .sum()
    .alias("exact_delaycode_match"),
])
print(summary)