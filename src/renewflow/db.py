"""Store validated RenewFlow observations in PostgreSQL."""

import os
import re

import pandas as pd
import psycopg

# load: write validated rows into PostgreSQL.

# [skim] benchmarks write to a separate database; each trial gets its own schema (see below).
BENCHMARK_DATABASE = "renewflow_benchmark"

_KEY = ["respondent", "hour_start_utc", "metric"]
# upsert = "insert, or update if the row already exists". This is what makes re-running safe (idempotent):
# - new (authority, hour, metric)       -> INSERT
# - existing key with a different value  -> UPDATE
# - existing key with the same value     -> nothing happens (the WHERE clause), counted as 0 changes
# so loading the same day twice never creates duplicates, and the second load reports 0 rows changed.
_UPSERT = """
    INSERT INTO hourly_observations (respondent, hour_start_utc, metric, value_mwh)
    VALUES (%s, %s, %s, %s)
    ON CONFLICT (respondent, hour_start_utc, metric) DO UPDATE
    SET value_mwh = EXCLUDED.value_mwh
    WHERE hourly_observations.value_mwh IS DISTINCT FROM EXCLUDED.value_mwh
"""
# same pattern for zone-level demand, keyed by (authority, hour, zone).
_UPSERT_SUBREGIONAL = """
    INSERT INTO hourly_subregional_demand (respondent, hour_start_utc, subregion, value_mwh)
    VALUES (%s, %s, %s, %s)
    ON CONFLICT (respondent, hour_start_utc, subregion) DO UPDATE
    SET value_mwh = EXCLUDED.value_mwh
    WHERE hourly_subregional_demand.value_mwh IS DISTINCT FROM EXCLUDED.value_mwh
"""


# [skim] open a connection using the .env settings. For benchmarks, point search_path at the
# trial's own schema (trial_<32 hex>) so every trial starts from empty tables.
def connect_observations(*, benchmark_schema: str | None = None) -> psycopg.Connection:
    password = os.environ.get("POSTGRES_PASSWORD")
    if not password:
        raise ValueError("set POSTGRES_PASSWORD in the runtime environment")
    database = os.environ.get("POSTGRES_DB") or "renewflow"
    options = {}
    if benchmark_schema is not None:
        if not re.fullmatch(r"trial_[0-9a-f]{32}", benchmark_schema):
            raise ValueError(
                "benchmark schema must be trial_ followed by 32 hexadecimal characters"
            )
        database = BENCHMARK_DATABASE
        options["options"] = f"-c search_path={benchmark_schema}"
    return psycopg.connect(
        host=os.environ.get("POSTGRES_HOST") or "127.0.0.1",
        port=os.environ.get("POSTGRES_PORT") or "5432",
        dbname=database,
        user=os.environ.get("POSTGRES_USER") or "renewflow",
        password=password,
        connect_timeout=5,
        autocommit=True,
        **options,
    )


# [skim] convert a DataFrame into plain tuples for the SQL statement, sorted by key.
def _day_rows(observations: pd.DataFrame, keys: list[str]):
    # Visit keys in the same order when more than one run writes the same day.
    batch = observations[keys + ["value_mwh"]].sort_values(keys)
    return (
        (respondent, hour_start.to_pydatetime(), series, value_mwh)
        for respondent, hour_start, series, value_mwh in batch.itertuples(
            index=False, name=None
        )
    )


def load_day(
    connection: psycopg.Connection,
    observations: pd.DataFrame,
    *,
    subregional: pd.DataFrame | None = None,
) -> int:
    """Upsert one validated day and return the number of inserted or updated rows."""
    # one transaction per authority-day: a day is either fully saved or not saved at all.
    # if the process dies halfway through a day, Postgres rolls that day back, and the
    # days already committed stay committed. Together with the upsert, a retry can just
    # start over from day 1: committed days are re-written with no changes.
    with connection.transaction(), connection.cursor() as cursor:
        cursor.executemany(_UPSERT, _day_rows(observations, _KEY))
        changed_rows = cursor.rowcount
        if subregional is not None:
            cursor.executemany(
                _UPSERT_SUBREGIONAL,
                _day_rows(subregional, ["respondent", "hour_start_utc", "subregion"]),
            )
            changed_rows += cursor.rowcount
    return changed_rows
