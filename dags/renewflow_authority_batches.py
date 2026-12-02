"""Run four extract, transform, and load chains against a benchmark schema."""

import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path

import psycopg
from airflow.sdk import dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException

# Loads some constants and functions from the batch module, which is shared with the 
# Python runner to ensure benchmark testing is consistent between the two runners.
from renewflow.batch import (
    AUTHORITY_COUNT, BATCH_DAG, LOAD_RETRIES, LOAD_RETRY_DELAY, authority_batch, execute_stage, read_batch_replay,
)
from renewflow.replay import replay_path

log = logging.getLogger(__name__)


# Shared helper function called by every Airflow @task to convert our Airflow conf runtime params into a 
# AuthorityBatch object so it can run one of the stages with the same code as the Python runner. 
# It returns the next current stages "XCom" value, which is what Airflow uses to pass data between tasks
def _run_stage(index: int, stage: str, source: str | None):
    """Pass the Airflow configuration and attempt to `renewflow.batch.execute_stage()`."""
    context = get_current_context()
    # Get our runtime params from conf 
    conf = context["dag_run"].conf or {}
    try:
        # Read the replay manifest and resolve the replay path to a file inside the replay directory.
        replay = read_batch_replay(replay_path(Path("/opt/airflow/replay"), conf["replay_manifest"]))
        # Create a AuthorityBatch object for the given authority
        batch = authority_batch(
            replay, index, conf["days"], conf["benchmark_schema"], conf.get("inject_load_failure", False),
        )
        # Run the ETL stage using the same code as the Python runner, return value becomes the XCom for the next task in the chain.
        return execute_stage(batch, stage, source, runner="airflow", attempt=context["ti"].try_number, emit=log.info)
    # Fail fast on certain unrecoverable errors, so Airflow can retry on recoverable ones (such as our InjectedLoadFailure)
    except (KeyError, OSError, TypeError, ValueError, psycopg.Error) as error:
        detail = str(error) if isinstance(error, ValueError) and not isinstance(error, psycopg.Error) else type(error).__name__
        # AirflowFailException is a special exception that tells Airflow to fail the task and not retry it
        raise AirflowFailException(f"{stage} failed: {detail}") from None

# extract function decorated with @task which turns it into an Airflow task generator, which can now be used in the DAG definition.
# retries set to 0 since we don't want to retry it
# returns the "raw" XCom value which is the output of the extract stage
@task(retries=0)
def extract(index: int) -> str:
    return _run_stage(index, "extract", None)


@task(retries=0)
def transform(index: int, source: str) -> str:
    return _run_stage(index, "transform", source)

# Want to retry here since our injected failure happens during the load stage, 
# do_xcom_push is False since we don't need to pass any data to the next task
@task(retries=LOAD_RETRIES, retry_delay=timedelta(seconds=LOAD_RETRY_DELAY), do_xcom_push=False)
def load(index: int, source: str) -> None:
    """Call `_run_stage()` to load staged data with Airflow's task retry policy."""
    _run_stage(index, "load", source)


# The @dag decorator turns the authority_batches function into an Airflow DAG generator, which defines the DAG structure.
# function body creates the tasks and sets up the dependencies between them, so that Airflow can execute them in the correct order.
@dag(
    dag_id=BATCH_DAG, schedule=None, start_date=datetime(2025, 1, 15, tzinfo=UTC),
    catchup=False, max_active_runs=1, tags=["renewflow", "benchmark"],
)
def authority_batches() -> None:
    # Create as many ETL chains as there are authorities
    for index in range(AUTHORITY_COUNT):
        # Create the extract task, with name of task_id
        raw = extract.override(task_id=f"extract_authority_{index}")(index)
        # If you put the XCom value as an argument to the next task, Airflow will implicitly create a dependency between the two tasks, 
        # so transform will not run until extract has completed and returned its XCom value.
        normalized = transform.override(task_id=f"transform_authority_{index}")(index, raw)
        load.override(task_id=f"load_authority_{index}")(index, normalized)


dag_instance = authority_batches()
