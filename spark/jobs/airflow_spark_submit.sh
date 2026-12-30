#!/usr/bin/env bash
set -euo pipefail

# The pip-installed launcher needs this interpreter before it reads --conf.
export PYSPARK_DRIVER_PYTHON=/home/airflow/spark-client/bin/python
export PYTHONPATH="/opt/lakehouse/jobs:${PYTHONPATH:-}"
JARS_DIR=/opt/lakehouse/jars
ICEBERG_RUNTIME_JAR="${JARS_DIR}/iceberg-spark-runtime-3.5_2.12-1.10.0.jar"
ICEBERG_AWS_JAR="${JARS_DIR}/iceberg-aws-bundle-1.10.0.jar"
POSTGRES_JAR="${JARS_DIR}/postgresql-42.7.11.jar"
OPENLINEAGE_JAR="${JARS_DIR}/openlineage-spark_2.12.jar"

JAR_ARGS=()
if [[ -f "${ICEBERG_RUNTIME_JAR}" && -f "${ICEBERG_AWS_JAR}" && -f "${POSTGRES_JAR}" ]]; then
  RUNTIME_JARS="${ICEBERG_RUNTIME_JAR},${ICEBERG_AWS_JAR},${POSTGRES_JAR}"
  DRIVER_CLASSPATH="${ICEBERG_RUNTIME_JAR}:${ICEBERG_AWS_JAR}:${POSTGRES_JAR}"
  if [[ -f "${OPENLINEAGE_JAR}" ]]; then
    DRIVER_CLASSPATH="${DRIVER_CLASSPATH}:${OPENLINEAGE_JAR}"
  fi
  JAR_ARGS+=(--jars "${RUNTIME_JARS}" --driver-class-path "${DRIVER_CLASSPATH}")
else
  JAR_ARGS+=(--packages "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.10.0,org.apache.iceberg:iceberg-aws-bundle:1.10.0,org.postgresql:postgresql:42.7.11")
  if [[ -f "${OPENLINEAGE_JAR}" ]]; then
    JAR_ARGS+=(--driver-class-path "${OPENLINEAGE_JAR}")
  fi
fi

exec /home/airflow/spark-client/bin/spark-submit \
  --master spark://spark-master:7077 \
  --deploy-mode client \
  --conf spark.driver.host=airflow-scheduler \
  --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.pyspark.driver.python=/home/airflow/spark-client/bin/python \
  --conf spark.pyspark.python=python3 \
  --conf spark.cores.max=2 \
  --conf spark.jars.ivy=/tmp/airflow-spark-ivy \
  --conf spark.eventLog.enabled=true \
  --conf spark.eventLog.dir=file:///tmp/spark-events \
  --executor-cores 1 \
  --executor-memory 1g \
  "${JAR_ARGS[@]}" \
  "$@"
