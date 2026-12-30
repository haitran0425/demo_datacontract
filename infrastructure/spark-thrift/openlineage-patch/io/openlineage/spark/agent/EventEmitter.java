package io.openlineage.spark.agent;

import io.openlineage.client.LineageCompatibility;
import io.openlineage.client.LineageConfig;
import io.openlineage.client.OpenLineage;
import io.openlineage.client.OpenLineageClient;
import io.openlineage.client.OpenLineageClientException;
import io.openlineage.client.OpenLineageClientUtils;
import io.openlineage.client.transports.TransportFactory;
import io.openlineage.client.utils.UUIDUtils;
import io.openlineage.spark.api.DebugConfig;
import io.openlineage.spark.api.SparkOpenLineageConfig;
import java.net.URISyntaxException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Drop-in patch for OpenLineage Spark 1.56.0's EventEmitter that strips self-referencing inputs
 * (datasets present in both inputs and outputs, typical of Iceberg incremental MERGE INTO queries)
 * so downstream catalogs like OpenMetadata 2.1.x do not render self-loop edges (T -> T).
 */
public class EventEmitter {
  private static final Logger log = LoggerFactory.getLogger(EventEmitter.class);

  private OpenLineageClient client;
  private Optional<String> overriddenAppName;
  private Optional<String> overriddenApplicationRunId;
  private String jobNamespace;
  private Optional<String> parentJobName;
  private Optional<String> parentJobNamespace;
  private Optional<UUID> parentRunId;
  private Optional<String> rootParentJobName;
  private Optional<String> rootParentJobNamespace;
  private Optional<UUID> rootParentRunId;
  private Optional<OpenLineage.ParentRunFacetJobFacets> parentJobFacets;
  private Optional<OpenLineage.ParentRunFacetRunFacets> parentRunFacets;
  private Optional<OpenLineage.RootJobFacets> rootParentJobFacets;
  private Optional<OpenLineage.RootRunFacets> rootParentRunFacets;
  private UUID applicationRunId;
  private String applicationJobName;
  private Optional<List<String>> customEnvironmentVariables;

  public EventEmitter(SparkOpenLineageConfig config, String applicationJobName)
      throws URISyntaxException {
    this.jobNamespace = config.getNamespace();
    this.parentJobName = Optional.ofNullable(config.getParentJobName());
    this.parentJobNamespace = Optional.ofNullable(config.getParentJobNamespace());
    this.parentRunId = convertToUUID(config.getParentRunId());
    this.rootParentJobName = Optional.ofNullable(config.getRootParentJobName());
    this.rootParentJobNamespace = Optional.ofNullable(config.getRootParentJobNamespace());
    this.rootParentRunId = convertToUUID(config.getRootParentRunId());
    this.parentJobFacets = Optional.ofNullable(config.getParentJobFacets());
    this.parentRunFacets = Optional.ofNullable(config.getParentRunFacets());
    this.rootParentJobFacets = Optional.ofNullable(config.getRootParentJobFacets());
    this.rootParentRunFacets = Optional.ofNullable(config.getRootParentRunFacets());
    this.overriddenAppName = Optional.ofNullable(config.getOverriddenAppName());
    this.overriddenApplicationRunId = Optional.ofNullable(config.getOverriddenApplicationRunId());
    this.customEnvironmentVariables =
        config.getFacetsConfig() != null
            ? (config.getFacetsConfig().getCustomEnvironmentVariables() != null
                ? Optional.of(Arrays.asList(config.getFacetsConfig().getCustomEnvironmentVariables()))
                : Optional.empty())
            : Optional.empty();

    List<String> disabledFacets =
        Stream.of(config.getFacetsConfig().getEffectiveDisabledFacets())
            .collect(Collectors.toList());
    Optional.ofNullable(config.getDebugConfig())
        .filter(DebugConfig::isSmartEnabled)
        .ifPresent(d -> disabledFacets.remove("debug"));

    this.client =
        OpenLineageClient.builder()
            .transport(new TransportFactory(config.getTransportConfig()).build())
            .disableFacets(disabledFacets.toArray(new String[0]))
            .lineageCompatibility(
                Optional.ofNullable(config.getLineageConfig())
                    .map(LineageConfig::getCompatibility)
                    .orElse(LineageCompatibility.NONE))
            .build();
    this.applicationJobName = this.overriddenAppName.orElse(applicationJobName);
    this.applicationRunId =
        this.overriddenApplicationRunId
            .map(UUID::fromString)
            .orElse(UUIDUtils.generateNewUUID());
  }

  public void emit(OpenLineage.RunEvent event) {
    OpenLineage.RunEvent sanitized = stripSelfInputs(event);
    try {
      this.client.emit(sanitized);
      if (log.isDebugEnabled()) {
        log.debug(
            "Emitting lineage completed successfully  with run id: {}: {}",
            sanitized.getRun().getRunId(),
            OpenLineageClientUtils.toJson(sanitized));
      } else {
        log.info(
            "Emitting lineage completed successfully with run id: {}",
            sanitized.getRun().getRunId());
      }
    } catch (OpenLineageClientException exception) {
      log.error("Could not emit lineage w/ exception", exception);
    }
  }

  static OpenLineage.RunEvent stripSelfInputs(OpenLineage.RunEvent event) {
    if (event == null) {
      return null;
    }
    List<OpenLineage.InputDataset> inputs = event.getInputs();
    List<OpenLineage.OutputDataset> outputs = event.getOutputs();
    if (inputs == null || inputs.isEmpty() || outputs == null || outputs.isEmpty()) {
      return event;
    }

    Set<String> outputKeys = new HashSet<>();
    for (OpenLineage.OutputDataset output : outputs) {
      outputKeys.addAll(datasetKeys(output));
    }
    if (outputKeys.isEmpty()) {
      return event;
    }

    List<OpenLineage.InputDataset> filteredInputs = new ArrayList<>(inputs.size());
    boolean removed = false;
    for (OpenLineage.InputDataset input : inputs) {
      if (isSelfDataset(input, outputKeys)) {
        removed = true;
      } else {
        filteredInputs.add(input);
      }
    }
    if (!removed) {
      return event;
    }

    return new OpenLineage(event.getProducer())
        .newRunEventBuilder()
        .eventTime(event.getEventTime())
        .eventType(event.getEventType())
        .run(event.getRun())
        .job(event.getJob())
        .inputs(filteredInputs)
        .outputs(outputs)
        .build();
  }

  private static boolean isSelfDataset(OpenLineage.Dataset dataset, Set<String> outputKeys) {
    for (String key : datasetKeys(dataset)) {
      if (outputKeys.contains(key)) {
        return true;
      }
    }
    return false;
  }

  private static Set<String> datasetKeys(OpenLineage.Dataset dataset) {
    Set<String> keys = new HashSet<>();
    if (dataset == null) {
      return keys;
    }
    String primary = normalizeKey(dataset.getNamespace(), dataset.getName());
    if (primary != null) {
      keys.add(primary);
    }
    OpenLineage.DatasetFacets facets = dataset.getFacets();
    if (facets != null
        && facets.getSymlinks() != null
        && facets.getSymlinks().getIdentifiers() != null) {
      for (OpenLineage.SymlinksDatasetFacetIdentifiers sym :
          facets.getSymlinks().getIdentifiers()) {
        if (sym != null) {
          String symKey = normalizeKey(sym.getNamespace(), sym.getName());
          if (symKey != null) {
            keys.add(symKey);
          }
        }
      }
    }
    return keys;
  }

  private static String normalizeKey(String namespace, String name) {
    if (namespace == null || name == null) {
      return null;
    }
    String ns = namespace.trim();
    while (ns.endsWith("/")) {
      ns = ns.substring(0, ns.length() - 1);
    }
    String nm = name.trim();
    while (nm.startsWith("/")) {
      nm = nm.substring(1);
    }
    while (nm.endsWith("/")) {
      nm = nm.substring(0, nm.length() - 1);
    }
    if (ns.isEmpty() || nm.isEmpty()) {
      return null;
    }
    return ns + "\0" + nm;
  }

  public void close() {
    try {
      this.client.close();
    } catch (Exception e) {
      log.error("Failed to close OpenLineage client", e);
    }
  }

  private static Optional<UUID> convertToUUID(String uuid) {
    try {
      return Optional.ofNullable(uuid).map(UUID::fromString);
    } catch (Exception e) {
      return Optional.empty();
    }
  }

  public OpenLineageClient getClient() {
    return this.client;
  }

  public Optional<String> getOverriddenAppName() {
    return this.overriddenAppName;
  }

  public Optional<String> getOverriddenApplicationRunId() {
    return this.overriddenApplicationRunId;
  }

  public String getJobNamespace() {
    return this.jobNamespace;
  }

  public Optional<String> getParentJobName() {
    return this.parentJobName;
  }

  public Optional<String> getParentJobNamespace() {
    return this.parentJobNamespace;
  }

  public Optional<UUID> getParentRunId() {
    return this.parentRunId;
  }

  public Optional<String> getRootParentJobName() {
    return this.rootParentJobName;
  }

  public Optional<String> getRootParentJobNamespace() {
    return this.rootParentJobNamespace;
  }

  public Optional<UUID> getRootParentRunId() {
    return this.rootParentRunId;
  }

  public Optional<OpenLineage.ParentRunFacetJobFacets> getParentJobFacets() {
    return this.parentJobFacets;
  }

  public Optional<OpenLineage.ParentRunFacetRunFacets> getParentRunFacets() {
    return this.parentRunFacets;
  }

  public Optional<OpenLineage.RootJobFacets> getRootParentJobFacets() {
    return this.rootParentJobFacets;
  }

  public Optional<OpenLineage.RootRunFacets> getRootParentRunFacets() {
    return this.rootParentRunFacets;
  }

  public UUID getApplicationRunId() {
    return this.applicationRunId;
  }

  public String getApplicationJobName() {
    return this.applicationJobName;
  }

  public void setApplicationJobName(String applicationJobName) {
    this.applicationJobName = applicationJobName;
  }

  public Optional<List<String>> getCustomEnvironmentVariables() {
    return this.customEnvironmentVariables;
  }
}
