import os
import sys


def required(name):
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Missing environment variable: {name}")
    return value


def escape(value):
    return (
        value.replace("\\", "\\\\")
        .replace("\n", "\\n")
        .replace("\r", "\\r")
        .replace("\t", "\\t")
        .replace(" ", "\\ ")
    )


properties = {
    "spark.sql.catalog.iceberg.jdbc.user":
        required("ICEBERG_JDBC_USER"),
    "spark.sql.catalog.iceberg.jdbc.password":
        required("ICEBERG_JDBC_PASSWORD"),
    "spark.sql.catalog.iceberg.s3.access-key-id":
        required("AWS_ACCESS_KEY_ID"),
    "spark.sql.catalog.iceberg.s3.secret-access-key":
        required("AWS_SECRET_ACCESS_KEY"),
    "spark.sql.catalog.iceberg.client.region":
        os.environ.get("AWS_REGION", "us-east-1"),
}

om_jwt = os.environ.get("OPENMETADATA_JWT_TOKEN", "").strip()
ol_disabled = os.environ.get("OPENLINEAGE_DISABLED", "").strip().lower() in ("1", "true", "yes")
if om_jwt and not ol_disabled:
    om_api = os.environ.get("OPENMETADATA_API_URL", "http://openmetadata-server:8585/api").strip().rstrip("/")
    om_base = om_api[:-4] if om_api.endswith("/api") else om_api
    properties.update(
        {
            "spark.extraListeners": "io.openlineage.spark.agent.OpenLineageSparkListener",
            "spark.openlineage.namespace": os.environ.get("OPENLINEAGE_NAMESPACE", "lakehouse_spark").strip()
            or "lakehouse_spark",
            "spark.openlineage.transport.type": "http",
            "spark.openlineage.transport.url": om_base,
            "spark.openlineage.transport.endpoint": "/api/v1/openlineage/lineage",
            "spark.openlineage.transport.auth.type": "api_key",
            "spark.openlineage.transport.auth.apiKey": om_jwt,
            "spark.openlineage.transport.timeoutInMillis": os.environ.get("OPENLINEAGE_TIMEOUT_MS", "5000").strip()
            or "5000",
            "spark.openlineage.columnLineage.datasetLineageEnabled": "true",
            "spark.openlineage.facets.disabled": "[spark_unknown;spark.logicalPlan]",
        }
    )

path = "/tmp/spark-thrift.properties"
fd = os.open(
    path,
    os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW,
    0o600,
)
os.fchmod(fd, 0o600)

with os.fdopen(fd, "w", encoding="utf-8") as config:
    for key, value in properties.items():
        config.write(f"{key}={escape(value)}\n")

launcher = "/opt/spark/sbin/start-thriftserver.sh"
os.execv(
    launcher,
    [launcher, "--properties-file", path, *sys.argv[1:]],
)