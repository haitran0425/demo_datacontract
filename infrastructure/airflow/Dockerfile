FROM apache/airflow:3.3.2-python3.10

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*

USER airflow
RUN python -m venv /home/airflow/spark-client \
    && /home/airflow/spark-client/bin/pip install --no-cache-dir pyspark==3.5.8 PyYAML==6.0.2

COPY infrastructure/airflow/dbt-requirements.txt /tmp/dbt-requirements.txt
RUN python -m venv /home/airflow/dbt-venv \
    && /home/airflow/dbt-venv/bin/pip install --no-cache-dir -r /tmp/dbt-requirements.txt

RUN python -m venv /home/airflow/datacontract-venv \
    && /home/airflow/datacontract-venv/bin/pip install --no-cache-dir "datacontract-cli[postgres,trino]"

USER root
RUN mkdir -p /opt/lakehouse/dbt-artifacts /opt/airflow/dags /opt/airflow/dag_generated_configs /opt/airflow/auth \
    && chown -R 50000:0 /opt/lakehouse /opt/airflow/dags /opt/airflow/dag_generated_configs /opt/airflow/auth

USER airflow
ARG OPENMETADATA_INGESTION_VERSION=2.1.2.0
RUN python -m pip install --no-cache-dir \
       "apache-airflow==3.3.2" \
       "astronomer-cosmos==1.14.2" \
       "openmetadata-managed-apis==${OPENMETADATA_INGESTION_VERSION}" \
       "openmetadata-ingestion[trino,postgres,dbt,pii-processor]==${OPENMETADATA_INGESTION_VERSION}" \
       "aiobotocore>=3.9.2" \
       "huggingface-hub<1.20" \
       "cachetools>=5.3,<8" \
    && python -m pip check \
    && python -c "import openmetadata_managed_apis.workflows.ingestion.registry"
