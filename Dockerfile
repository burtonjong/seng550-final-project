# Dockerfile for RenewFlow Airflow image
#Get uv image as a temp build 
FROM ghcr.io/astral-sh/uv:0.12.17 AS uv
#Apache Airflow image with Python 3.12 as final image
FROM apache/airflow:3.3.2-python3.12
#copy uv binary from uv image to airflow image
COPY --from=uv /uv /usr/local/bin/uv
#Set working directory to /opt/renewflow and copy project files
WORKDIR /opt/renewflow
COPY pyproject.toml uv.lock ./
COPY src ./src
COPY docker/airflow_bootstrap.py /opt/airflow/airflow_bootstrap.py

# Export the project's dependencies and install them alongside Airflow
RUN uv export --locked --no-dev --no-emit-project --no-hashes -o /tmp/renewflow-requirements.txt \
    && pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/renewflow-requirements.txt \
    && pip check \
    && mkdir -p /opt/airflow/local

#Set python path to include the src directory for module imports
ENV PYTHONPATH=/opt/renewflow/src
# Set the default working directory to the Airflow directory.
WORKDIR /opt/airflow
