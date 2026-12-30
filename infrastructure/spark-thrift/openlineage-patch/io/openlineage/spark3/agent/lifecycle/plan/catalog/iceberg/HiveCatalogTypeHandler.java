package io.openlineage.spark3.agent.lifecycle.plan.catalog.iceberg;

import io.openlineage.client.utils.DatasetIdentifier;
import io.openlineage.spark.agent.lifecycle.plan.catalog.DatasetIdentifierContext;
import io.openlineage.spark.agent.util.GoogleCloudPlatformUtils;
import io.openlineage.spark.agent.util.PathUtils;
import io.openlineage.spark.agent.util.SparkConfUtils;
import io.openlineage.spark.api.OpenLineageContext;
import io.openlineage.spark3.agent.lifecycle.plan.catalog.MissingDatasetIdentifierCatalogException;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.Arrays;
import java.util.Collections;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Drop-in patch for OpenLineage Spark 1.56.0's HiveCatalogTypeHandler adding Iceberg JDBC catalog
 * support. Upstream IcebergHandler falls back to HiveCatalogTypeHandler for type=jdbc catalogs,
 * which previously failed in PathUtils.prepareHiveUri() on opaque jdbc:... URIs.
 */
class HiveCatalogTypeHandler extends BaseCatalogTypeHandler {
  private static final Logger log = LoggerFactory.getLogger(HiveCatalogTypeHandler.class);
  private static final String HIVE_CATALOG_TYPE = "hive";
  private static final String ICEBERG_PATH_IDENTIFIER_CLASS_NAME =
      "org.apache.iceberg.spark.PathIdentifier";

  @Override
  String getType() {
    return HIVE_CATALOG_TYPE;
  }

  @Override
  boolean matchesCatalogType(Map<String, String> catalogConf) {
    return HIVE_CATALOG_TYPE.equalsIgnoreCase(catalogConf.get("type"));
  }

  @Override
  DatasetIdentifier getPrimaryIdentifier(
      DatasetIdentifierContext context, Map<String, String> catalogConf) {
    SparkSession sparkSession = context.resolveSparkSession();
    Identifier identifier = context.getIdentifier();
    TableCatalog catalog = context.getCatalog();
    String warehouse = catalogConf.get("warehouse");

    boolean isDefaultIcebergCatalog = "default_iceberg".equals(catalog.name());
    boolean isBlankWarehouse = warehouse == null || warehouse.trim().isEmpty();
    boolean isPathIdentifier =
        ICEBERG_PATH_IDENTIFIER_CLASS_NAME.equals(identifier.getClass().getName());

    if (isDefaultIcebergCatalog && isBlankWarehouse && isPathIdentifier) {
      if (log.isDebugEnabled()) {
        log.debug(
            "Encountered an Iceberg-formatted dataset ({}) that does not belong to the configured Iceberg catalog (catalog={})",
            identifierToString(identifier),
            catalog.name());
      }
      return getTableLocation(context)
          .map(PathUtils::fromPath)
          .orElseThrow(
              () ->
                  new MissingDatasetIdentifierCatalogException(
                      String.format(
                          "Unable to determine the location of the Iceberg dataset %s in catalog %s",
                          identifierToString(identifier), catalog.name())));
    }

    DatasetIdentifier primary = super.getPrimaryIdentifier(context, catalogConf);
    String uriProp = catalogConf.get("uri");
    if (isJdbcCatalog(catalogConf, uriProp)) {
      return primary.withSymlink(
          new DatasetIdentifier.Symlink(
              formatJdbcTableName(catalog, identifier),
              formatJdbcNamespace(uriProp),
              DatasetIdentifier.SymlinkType.TABLE));
    }

    try {
      return primary.withSymlink(
          new DatasetIdentifier.Symlink(
              identifier.toString(),
              PathUtils.prepareHiveUri(getUri(sparkSession, catalogConf)).toString(),
              DatasetIdentifier.SymlinkType.TABLE));
    } catch (URISyntaxException e) {
      throw new IllegalArgumentException(
          String.format("Invalid Iceberg catalog URI '%s'", uriProp), e);
    }
  }

  private static boolean isJdbcCatalog(Map<String, String> catalogConf, String uriProp) {
    if ("jdbc".equalsIgnoreCase(catalogConf.get("type"))) {
      return true;
    }
    String catalogImpl = catalogConf.get("catalog-impl");
    if (catalogImpl != null && catalogImpl.endsWith("JdbcCatalog")) {
      return true;
    }
    return uriProp != null && uriProp.toLowerCase(Locale.ROOT).startsWith("jdbc:");
  }

  private static String formatJdbcNamespace(String rawUri) {
    if (rawUri == null || rawUri.trim().isEmpty()) {
      return "jdbc";
    }
    String trimmed = rawUri.trim();
    String stripped =
        trimmed.toLowerCase(Locale.ROOT).startsWith("jdbc:") ? trimmed.substring(5) : trimmed;
    try {
      URI parsed = new URI(stripped);
      String scheme = parsed.getScheme();
      if ("postgresql".equalsIgnoreCase(scheme)) {
        scheme = "postgres";
      }
      if (scheme != null && parsed.getAuthority() != null) {
        String path = parsed.getPath();
        return new URI(
                scheme.toLowerCase(Locale.ROOT),
                parsed.getAuthority(),
                (path == null || path.isEmpty()) ? null : path,
                null,
                null)
            .toString();
      }
    } catch (URISyntaxException e) {
      log.debug("Failed to parse Iceberg JDBC URI '{}', falling back to stripped form", rawUri, e);
    }
    return stripped;
  }

  private static String formatJdbcTableName(TableCatalog catalog, Identifier identifier) {
    StringBuilder sb = new StringBuilder();
    String catalogName = catalog != null ? catalog.name() : null;
    if (catalogName != null && !catalogName.trim().isEmpty()) {
      sb.append(catalogName.trim()).append('.');
    }
    String[] ns = identifier.namespace();
    if (ns != null) {
      for (String part : ns) {
        if (part != null && !part.trim().isEmpty()) {
          sb.append(part.trim()).append('.');
        }
      }
    }
    sb.append(identifier.name());
    return sb.toString();
  }

  private static URI getUri(SparkSession sparkSession, Map<String, String> catalogConf)
      throws URISyntaxException {
    String uriProp = catalogConf.get("uri");
    if (uriProp == null) {
      return SparkConfUtils.getMetastoreUri(sparkSession.sparkContext())
          .orElseThrow(() -> new MissingDatasetIdentifierCatalogException(HIVE_CATALOG_TYPE));
    }
    return new URI(uriProp);
  }

  @Override
  Optional<DatasetIdentifier.Symlink> getSymlinkIdentifiers(
      SparkSession sparkSession, Map<String, String> catalogConf, String tableName) {
    return Optional.empty();
  }

  private String identifierToString(Identifier identifier) {
    String[] ns = identifier.namespace();
    String nsStr = ns.length > 1 ? Arrays.toString(ns) : (ns.length == 1 ? ns[0] : "");
    return String.format(
        "%s(namespace=%s; name=%s)",
        identifier.getClass().getSimpleName(), nsStr, identifier.name());
  }

  @Override
  Map<String, String> catalogProperties(
      Map<String, String> catalogConf, OpenLineageContext context) {
    String uriProp = catalogConf.get("uri");
    boolean blankUri = uriProp == null || uriProp.trim().isEmpty();
    return context
        .getSparkContext()
        .flatMap(
            sc ->
                SparkConfUtils.getMetastoreUris(sc)
                    .filter(
                        uris -> blankUri || Arrays.asList(uris.split(",")).contains(uriProp))
                    .flatMap(
                        uris ->
                            GoogleCloudPlatformUtils.getDataprocMetastoreProperties(sc.getConf())))
        .orElseGet(Collections::emptyMap);
  }
}
