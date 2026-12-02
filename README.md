# RenewFlow

RenewFlow is a SENG 550 project that compares sequential Python and Apache Airflow on the same renewable-energy ETL workload. It imports local EIA-930 Balance and Subregion CSVs, validates hourly solar generation, wind generation, and demand, and publishes observations and SQL summaries to PostgreSQL. PostgreSQL and Airflow run locally in Docker Compose.

The benchmark reads the original CSV files during four independent Extract → Transform → Load chains and compares sequential Python with Airflow at one and four task slots. The default 2024–2025 dataset supports 1-, 7-, 30-, 334-, and 700-day workloads. Trials measure wall time, throughput, task overlap, and recovery from a controlled load failure. [Benchmark guide](docs/BENCHMARKS.md)

## Install and configure

Start Docker Desktop or OrbStack, install [uv](https://docs.astral.sh/uv/getting-started/installation/), and run these commands from the repository root.

```sh
uv python install 3.12
uv sync --locked
test -f .env || cp .env.example .env
```

Edit the single `.env` file. Set `POSTGRES_PASSWORD`, `AIRFLOW_DB_PASSWORD`, and `AIRFLOW_UI_PASSWORD` to whatever you want. Generate a value for `AIRFLOW_JWT_SECRET` with `openssl rand -hex 32`. Keep the database passwords consistent when reusing a Docker volume.

You don't have to set `RENEWFLOW_TEST_DATABASE_URL` if you don't plan on running tests.

PostgreSQL defaults to host port `5432`. If another service already uses it, set `POSTGRES_PORT=5433`. Airflow defaults to `AIRFLOW_UI_PORT=8080`.

## Getting data for the benchmarks

Download the dataset off of Zenodo: https://zenodo.org/records/24438986

Our group downloaded data for 2024 and 2025. Please do the same.

In the root of the repository, please create a folder called `data`, and put the `balance` and `subregion` csvs in the folder. The `data` folder should now contain 8 csvs. (4 for 2024, 4 for 2025).

## Start the local stack

```sh
mkdir -p data .renewflow/staging
docker compose --profile airflow up -d --build --wait
```

`airflow-init` is a one-time migration job. It should exit with code `0`. PostgreSQL, the Airflow API, the scheduler, and the DAG processor should keep running.

## Verify startup

```sh
docker compose --profile airflow exec -T airflow-dag-processor airflow dags list-import-errors
```

Confirm there are no DAG import errors. Open `http://localhost:8080` or the port in `AIRFLOW_UI_PORT`. Sign in as `renewflow` using `AIRFLOW_UI_PASSWORD` and confirm you can see `renewflow_authority_batches`. If initialization fails, inspect `docker compose --profile airflow logs --tail=80 airflow-init`.

## What to run next

| Goal                                         | Guide                                        |
| -------------------------------------------- | -------------------------------------------- |
| Collect or regenerate IEEE benchmark results | [Benchmark instructions](docs/BENCHMARKS.md) |
| Run pytest and PostgreSQL integration checks | [Testing](docs/TESTING.md)                   |
