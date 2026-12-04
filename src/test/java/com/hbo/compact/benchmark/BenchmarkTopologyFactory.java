package com.hbo.compact.benchmark;

import com.hbo.compact.cdc.CdcPaths;
import com.hbo.compact.cdc.MessageHasher;
import com.hbo.compact.cdc.CdcMetricsReporter;
import com.hbo.compact.keyformatter.KeyFormatterComposer;
import com.hbo.compact.keyformatter.KeyFormatterMapper;
import com.hbo.compact.keyformatter.functions.ToLowerCase;
import com.hbo.compact.property.DatabusMetadataProperties;
import com.hbo.compact.property.FilterProperties;
import com.hbo.compact.property.KeepProperties;
import com.hbo.compact.property.KeyFormattersProperties;
import com.hbo.compact.property.LogsProperties;
import com.hbo.compact.property.ProcessorsProperties;
import com.hbo.compact.property.TopicsProperties;
import com.hbo.compact.service.FilterValuesAnyMatch;
import com.hbo.compact.service.Keep;
import com.hbo.compact.service.databus.SetDatabusEventLineage;
import com.hbo.compact.topology.CdcTopology;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.springframework.test.util.ReflectionTestUtils;

/**
 * Construit la topologie avec la configuration de src/test/resources/application-test.yml.
 *
 * <p>C'est le seul fichier du banc qui dépend de l'implémentation mesurée.
 */
final class BenchmarkTopologyFactory {
  static final String INPUT = "input-topic";
  static final String OUTPUT = "output-topic";

  static final List<String> KEEP_FIELDS =
      List.of(
          "/@timestamp", "/databus", "/user/id", "/user/domain",
          "/inventory/application/alias", "/inventory/application/business/criticality",
          "/inventory/application/code", "/inventory/application/code_computed",
          "/inventory/application/computed2", "/inventory/application/operator/ou",
          "/inventory/application/operator_code", "/inventory/application/owner/uid",
          "/inventory/application/portfolio/operator", "/inventory/application/production/ou",
          "/inventory/asset/category", "/inventory/asset/department/value", "/inventory/asset/environment",
          "/inventory/asset/fqdn", "/inventory/asset/ip", "/inventory/asset/name", "/inventory/asset/os",
          "/inventory/asset/owner/entity", "/inventory/asset/owner/name", "/inventory/asset/owner/reference",
          "/inventory/asset/portfolio/owner", "/inventory/asset/status",
          "/hr/ou/full_name", "/hr/ou/id", "/hr/user/building_name",
          "/hr/user/city", "/hr/user/continent", "/hr/user/business_line",
          "/hr/user/country", "/hr/user/secteam/email", "/hr/user/secteam/group",
          "/hr/user/direct_email", "/hr/user/entity", "/hr/user/first_name",
          "/hr/user/full_name", "/hr/user/group_email", "/hr/user/id",
          "/hr/user/job_title", "/hr/user/last_name", "/hr/user/legal_entity",
          "/hr/user/long_term_absence_indicator", "/hr/user/mail",
          "/hr/user/manager/full_name", "/hr/user/manager/id",
          "/hr/user/manager/mail", "/hr/user/job_family", "/hr/user/ou_id",
          "/hr/user/principal_ou", "/hr/user/second_ou", "/hr/user/assistant_id",
          "/hr/user/status_group_id");

  private BenchmarkTopologyFactory() {}

  static Topology build(Clock clock) {
    var paths = new LogsProperties.Paths();
    paths.setHash("/cdc/hash");
    paths.setStatus("/cdc/status");
    paths.setTimestamp("/@timestamp");
    var cdcPaths = CdcPaths.from(paths);

    var topics = new TopicsProperties();
    topics.setInputTopic(INPUT);
    topics.setOutputTopic(OUTPUT);
    topics.setCdcStore("cdc-store");
    topics.setDeduplicationStore("deduplication-store");

    var hash = new LogsProperties.Hash();
    hash.setInclude(List.of("/hr", "/inventory", "/user"));

    var dedup = new ProcessorsProperties.Deduplication();
    // durées de application-test.yml réduites (20 min -> 20 s, 5 min -> 5 s, 1 j -> 30 s)
    dedup.setEmitInterval(Duration.ofSeconds(20));
    dedup.setPunctuationInterval(Duration.ofSeconds(5));
    var expiration = new ProcessorsProperties.Expiration();
    expiration.setRetention(Duration.ofDays(15));
    expiration.setPunctuationInterval(Duration.ofSeconds(30));
    var processors = new ProcessorsProperties();
    processors.setDeduplication(dedup);
    processors.setExpiration(expiration);

    var keepProperties = new KeepProperties();
    keepProperties.setFields(KEEP_FIELDS);

    var filterProperties = new FilterProperties();
    filterProperties.setAnyMatch(Map.of("/inventory/asset/category", "Server Chassis"));

    var keyFormatters = new KeyFormattersProperties();
    keyFormatters.setKeyFormatters(List.of());

    var databus = new DatabusMetadataProperties();
    databus.setFlowName("topic-compact");

    var lineage = new SetDatabusEventLineage(clock, "bench-host");
    ReflectionTestUtils.setField(lineage, "appName", "kstream-compact");

    var composer = new KeyFormatterComposer(new KeyFormatterMapper(List.of(new ToLowerCase())));

    var builder = new StreamsBuilder();
    var topology =
        new CdcTopology(
            topics,
            processors,
            keyFormatters,
            databus,
            lineage,
            new Keep(keepProperties),
            new FilterValuesAnyMatch(filterProperties),
            new MessageHasher(hash, cdcPaths),
            clock,
            composer,
            new CdcMetricsReporter(),
            cdcPaths);
    ReflectionTestUtils.invokeMethod(topology, "process", builder);
    return builder.build();
  }
}
