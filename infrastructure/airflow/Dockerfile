FROM apache/spark:3.5.8-scala2.12-java17-python3-r-ubuntu AS openlineage-builder

USER root
ARG OPENLINEAGE_SPARK_VERSION=1.56.0
RUN mkdir -p /tmp/lakehouse-jars /tmp/openlineage-classes
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.10.0/iceberg-spark-runtime-3.5_2.12-1.10.0.jar /tmp/lakehouse-jars/
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.10.0/iceberg-aws-bundle-1.10.0.jar /tmp/lakehouse-jars/
ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.11/postgresql-42.7.11.jar /tmp/lakehouse-jars/
ADD https://repo1.maven.org/maven2/io/openlineage/openlineage-spark_2.12/${OPENLINEAGE_SPARK_VERSION}/openlineage-spark_2.12-${OPENLINEAGE_SPARK_VERSION}.jar /tmp/lakehouse-jars/openlineage-spark_2.12.jar
COPY infrastructure/spark-thrift/openlineage-patch /tmp/openlineage-patch
RUN javac -cp "/opt/spark/jars/*:/tmp/lakehouse-jars/*" \
        -d /tmp/openlineage-classes \
        /tmp/openlineage-patch/io/openlineage/spark3/agent/lifecycle/plan/catalog/iceberg/HiveCatalogTypeHandler.java \
        /tmp/openlineage-patch/io/openlineage/spark/agent/EventEmitter.java \
    && jar uf /tmp/lakehouse-jars/openlineage-spark_2.12.jar -C /tmp/openlineage-classes . \
    && chmod 644 /tmp/lakehouse-jars/*.jar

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

USER root
RUN mkdir -p /opt/lakehouse/jars
COPY --from=openlineage-builder /tmp/lakehouse-jars/ /opt/lakehouse/jars/
USER airflow
