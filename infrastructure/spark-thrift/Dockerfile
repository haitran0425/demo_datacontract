FROM apache/spark:3.5.8-scala2.12-java17-python3-r-ubuntu

USER root

ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.10.0/iceberg-spark-runtime-3.5_2.12-1.10.0.jar /opt/spark/jars/

ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.10.0/iceberg-aws-bundle-1.10.0.jar /opt/spark/jars/

ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.11/postgresql-42.7.11.jar /opt/spark/jars/

ARG OPENLINEAGE_SPARK_VERSION=1.56.0
ADD https://repo1.maven.org/maven2/io/openlineage/openlineage-spark_2.12/${OPENLINEAGE_SPARK_VERSION}/openlineage-spark_2.12-${OPENLINEAGE_SPARK_VERSION}.jar /opt/spark/jars/

COPY openlineage-patch /tmp/openlineage-patch
RUN mkdir -p /tmp/openlineage-classes \
    && javac -cp "/opt/spark/jars/*" \
        -d /tmp/openlineage-classes \
        /tmp/openlineage-patch/io/openlineage/spark3/agent/lifecycle/plan/catalog/iceberg/HiveCatalogTypeHandler.java \
        /tmp/openlineage-patch/io/openlineage/spark/agent/EventEmitter.java \
    && jar uf /opt/spark/jars/openlineage-spark_2.12-${OPENLINEAGE_SPARK_VERSION}.jar -C /tmp/openlineage-classes . \
    && rm -rf /tmp/openlineage-patch /tmp/openlineage-classes \
    && chmod 644 \
    /opt/spark/jars/iceberg-spark-runtime-3.5_2.12-1.10.0.jar \
    /opt/spark/jars/iceberg-aws-bundle-1.10.0.jar \
    /opt/spark/jars/postgresql-42.7.11.jar \
    /opt/spark/jars/openlineage-spark_2.12-${OPENLINEAGE_SPARK_VERSION}.jar

COPY --chmod=644 start-thrift.py /opt/spark/start-thrift.py

USER spark