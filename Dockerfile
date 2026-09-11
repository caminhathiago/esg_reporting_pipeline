FROM apache/airflow:3.3.1-python3.12

USER root

# Install system dependencies required by geospatial packages
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        gdal-bin \
        libgdal-dev \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow

# Copy project metadata and source code
COPY --chown=airflow:root pyproject.toml /opt/airflow/pyproject.toml
COPY --chown=airflow:root src/ /opt/airflow/src/

# Install the project as a Python package
RUN pip install --no-cache-dir .