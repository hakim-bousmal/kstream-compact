package com.hbo.compact.topology;

import static com.hbo.compact.topology.CdcTopology.JSON_NODE_SERDE;
import static com.hbo.compact.topology.CdcTopology.STRING_SERDE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.hbo.compact.cdc.CdcMessageBridge;
import com.hbo.compact.cdc.CdcMetricsReporter;
import com.hbo.compact.cdc.ChangeEventType;
import com.hbo.compact.keyformatter.KeyFormatterComposer;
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
import java.io.Closeable;
import java.io.IOException;
import java.lang.reflect.Field;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.function.UnaryOperator;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.state.KeyValueStore;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

class CdcTopologyTest {

  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
  private static final Instant BASE_INSTANT = Instant.parse("2026-03-31T00:00:00Z");
  private static final String INPUT_TOPIC = "cdc-input";
  private static final String OUTPUT_TOPIC = "cdc-output";
  private static final String CDC_STORE = "cdc-store";
  private static final String DEDUPLICATION_STORE = "deduplication-store";

  @Test
  void insert_should_emit_insert_after_dedup_window() throws Exception {
    try (TopologyHarness harness = newHarness()) {
      harness.input.pipeInput(
          "1", json("""
              {"id":1,"name":"Alice","@timestamp":"2026-03-31T00:00:00Z"}
              """));

      harness.advance(Duration.ofMinutes(21));

      var records = harness.output.readRecordsToList();
      assertThat(records).hasSize(1);
      assertThat(records.getFirst().key()).isEqualTo("1");
      assertThat(records.getFirst().value().at("/cdc/status").textValue())
          .isEqualTo(ChangeEventType.INSERT.name());
      assertThat(records.getFirst().value().at("/name").textValue()).isEqualTo("Alice");
    }
  }

  @Test
  void update_should_emit_update_after_second_window() throws Exception {
    try (TopologyHarness harness = newHarness()) {
      harness.input.pipeInput(
          "1", json("""
              {"id":1,"name":"Alice","@timestamp":"2026-03-31T00:00:00Z"}
              """));
      harness.advance(Duration.ofMinutes(21));

      var first = harness.output.readRecordsToList();
      assertThat(first).hasSize(1);
      assertThat(first.getFirst().value().at("/cdc/status").textValue())
          .isEqualTo(ChangeEventType.INSERT.name());
      assertThat(first.getFirst().value().at("/name").textValue()).isEqualTo("Alice");

      harness.input.pipeInput(
          "1", json("""
              {"id":1,"name":"Bob","@timestamp":"2026-03-31T00:10:00Z"}
              """));
      harness.advance(Duration.ofMinutes(21));

      assertThat(harness.cdcStore.get("1").at("/name").textValue()).isEqualTo("Bob");
      var records = harness.output.readRecordsToList();
      assertThat(records).hasSize(1);
      assertThat(records.getFirst().value().at("/cdc/status").textValue())
          .isEqualTo(ChangeEventType.UPDATE.name());
      assertThat(records.getFirst().value().at("/name").textValue()).isEqualTo("Bob");
    }
  }

  @Test
  void stasis_should_emit_no_output_when_same_payload_reappears_in_a_new_window()
      throws Exception {
    try (TopologyHarness harness = newHarness()) {
      harness.input.pipeInput(
          "1", json("""
              {"id":1,"name":"Alice","@timestamp":"2026-03-31T00:00:00Z"}
              """));
      harness.advance(Duration.ofMinutes(21));
      harness.output.readRecordsToList();

      harness.input.pipeInput(
          "1", json("""
              {"id":1,"name":"Alice","@timestamp":"2026-03-31T00:00:00Z"}
              """));
      harness.advance(Duration.ofMinutes(21));

      assertThat(harness.output.isEmpty()).isTrue();
      assertThat(harness.cdcStore.get("1").at("/name").textValue()).isEqualTo("Alice");
    }
  }

  @Test
  void field_reordering_should_not_emit_update_when_payload_is_semantically_identical()
      throws Exception {
    try (TopologyHarness harness = newHarness()) {
      harness.input.pipeInput(
          "1",
          json("""
              {"id":1,"name":"Alice","active":true,"@timestamp":"2026-03-31T00:00:00Z"}
              """));
      harness.advance(Duration.ofMinutes(21));
      harness.output.readRecordsToList();

      harness.input.pipeInput(
          "1",
          json("""
              {"active":true,"@timestamp":"2026-03-31T00:00:00Z","name":"Alice","id":1}
              """));
      harness.advance(Duration.ofMinutes(21));

      assertThat(harness.output.isEmpty()).isTrue();
      assertThat(harness.cdcStore.get("1").at("/name").textValue()).isEqualTo("Alice");
    }
  }

  @Test
  void source_tombstone_should_emit_expire_and_tombstone_after_dedup_window() throws Exception {
    try (TopologyHarness harness = newHarness()) {
      harness.input.pipeInput(
          "1", json("""
              {"id":1,"name":"Alice","@timestamp":"2026-03-31T00:00:00Z"}
              """));
      harness.advance(Duration.ofMinutes(21));
      harness.output.readRecordsToList();

      harness.input.pipeInput("1", null);
      assertThat(harness.output.isEmpty()).isTrue();

      harness.advance(Duration.ofMinutes(21));

      var records = harness.output.readRecordsToList();
      assertThat(records).hasSize(2);
      assertThat(records.getFirst().value().at("/cdc/status").textValue())
          .isEqualTo(ChangeEventType.DELETE.name());
      assertThat(records.get(1).value()).isNull();
      assertThat(harness.cdcStore.get("1")).isNull();
    }
  }

  @Test
  void tombstone_for_never_seen_key_should_emit_nothing() throws Exception {
    try (TopologyHarness harness = newHarness()) {
      harness.input.pipeInput("missing", null);

      harness.advance(Duration.ofMinutes(21));

      assertThat(harness.output.isEmpty()).isTrue();
      assertThat(harness.cdcStore.get("missing")).isNull();
    }
  }

  @Test
  void repeated_tombstones_should_not_extend_the_original_dedup_window() throws Exception {
    try (TopologyHarness harness = newHarness()) {
      harness.input.pipeInput(
          "1", json("""
              {"id":1,"name":"Alice","@timestamp":"2026-03-31T00:00:00Z"}
              """));
      harness.advance(Duration.ofMinutes(21));
      harness.output.readRecordsToList();

      harness.input.pipeInput("1", null);
      harness.advance(Duration.ofMinutes(19));
      harness.input.pipeInput("1", null);

      assertThat(harness.output.isEmpty()).isTrue();

      harness.advance(Duration.ofMinutes(2));

      var records = harness.output.readRecordsToList();
      assertThat(records).hasSize(2);
      assertThat(records.getFirst().value().at("/cdc/status").textValue())
          .isEqualTo(ChangeEventType.DELETE.name());
      assertThat(records.get(1).value()).isNull();
    }
  }

  @Test
  void tombstone_followed_by_next_non_null_should_emit_only_one_message() throws Exception {
    try (TopologyHarness harness = newHarness()) {
      harness.input.pipeInput(
          "1", json("""
              {"id":1,"name":"Alice","@timestamp":"2026-03-31T00:00:00Z"}
              """));
      harness.advance(Duration.ofMinutes(21));
      harness.output.readRecordsToList();

      harness.input.pipeInput("1", null);
      harness.input.pipeInput(
          "1", json("""
              {"id":1,"name":"Bob","@timestamp":"2026-03-31T00:10:00Z"}
              """));

      assertThat(harness.output.isEmpty()).isTrue();

      harness.advance(Duration.ofMinutes(21));

      var records = harness.output.readRecordsToList();
      assertThat(records).hasSize(1);
      assertThat(records.getFirst().value().at("/cdc/status").textValue())
          .isEqualTo(ChangeEventType.UPDATE.name());
      assertThat(records.getFirst().value().at("/name").textValue()).isEqualTo("Bob");
    }
  }

  // Corps non visible dans la vidéo : reconstitué
  @Test
  void retention_expiry_should_delete_stale_record_on_punctuation() throws Exception {
    try (TopologyHarness harness = newHarness()) {
      harness.input.pipeInput(
          "1", json("""
              {"id":1,"name":"Alice","@timestamp":"2026-03-01T00:00:00Z"}
              """));
      harness.advance(Duration.ofMinutes(21));
      harness.output.readRecordsToList();

      harness.advance(Duration.ofDays(1));

      var records = harness.output.readRecordsToList();
      assertThat(records).hasSize(2);
      assertThat(records.getFirst().value().at("/cdc/status").textValue())
          .isEqualTo(ChangeEventType.EXPIRE.name());
      assertThat(records.get(1).value()).isNull();
      assertThat(harness.cdcStore.get("1")).isNull();
    }
  }

  // Début non visible dans la vidéo : reconstitué (seule la fin "advance 2 min -> INSERT Bob"
  // est visible)
  @Test
  void latest_value_in_dedup_window_should_be_emitted() throws Exception {
    try (TopologyHarness harness = newHarness()) {
      harness.input.pipeInput(
          "1", json("""
              {"id":1,"name":"Alice","@timestamp":"2026-03-31T00:00:00Z"}
              """));
      harness.advance(Duration.ofMinutes(19));
      harness.input.pipeInput(
          "1", json("""
              {"id":1,"name":"Bob","@timestamp":"2026-03-31T00:19:00Z"}
              """));

      assertThat(harness.output.isEmpty()).isTrue();

      harness.advance(Duration.ofMinutes(2));

      var records = harness.output.readRecordsToList();
      assertThat(records).hasSize(1);
      assertThat(records.getFirst().value().at("/cdc/status").textValue())
          .isEqualTo(ChangeEventType.INSERT.name());
      assertThat(records.getFirst().value().at("/name").textValue()).isEqualTo("Bob");
    }
  }

  @Test
  void repeated_updates_after_an_emit_should_start_a_fresh_dedup_window() throws Exception {
    try (TopologyHarness harness = newHarness()) {
      harness.input.pipeInput(
          "1", json("""
              {"id":1,"name":"Alice","@timestamp":"2026-03-31T00:00:00Z"}
              """));

      harness.advance(Duration.ofMinutes(19).plusSeconds(59));
      assertThat(harness.output.isEmpty()).isTrue();

      harness.input.pipeInput(
          "1", json("""
              {"id":1,"name":"Bob","@timestamp":"2026-03-31T00:19:59Z"}
              """));
      harness.advance(Duration.ofSeconds(2));

      var records = harness.output.readRecordsToList();
      assertThat(records).hasSize(1);
      assertThat(records.getFirst().value().at("/cdc/status").textValue())
          .isEqualTo(ChangeEventType.INSERT.name());
      assertThat(records.getFirst().value().at("/name").textValue()).isEqualTo("Bob");

      // Suite non visible dans la vidéo : reconstituée
      harness.advance(Duration.ofMinutes(19).plusSeconds(57));
      harness.input.pipeInput(
          "1", json("""
              {"id":1,"name":"Carol","@timestamp":"2026-03-31T00:39:58Z"}
              """));

      assertThat(harness.output.isEmpty()).isTrue();

      harness.advance(Duration.ofMinutes(21));

      var updates = harness.output.readRecordsToList();
      assertThat(updates).hasSize(1);
      assertThat(updates.getFirst().value().at("/cdc/status").textValue())
          .isEqualTo(ChangeEventType.UPDATE.name());
      assertThat(updates.getFirst().value().at("/name").textValue()).isEqualTo("Carol");
    }
  }

  private static TopologyHarness newHarness() {
    initCdcMessageBridgePaths();

    var clock = Clock.fixed(BASE_INSTANT, ZoneOffset.UTC);

    var topicsProperties = new TopicsProperties();
    topicsProperties.setInputTopic(INPUT_TOPIC);
    topicsProperties.setOutputTopic(OUTPUT_TOPIC);
    topicsProperties.setCdcStore(CDC_STORE);
    topicsProperties.setDeduplicationStore(DEDUPLICATION_STORE);

    var hash = new LogsProperties.Hash();

    var cdc = new ProcessorsProperties.Expiration();
    cdc.setRetention(Duration.ofDays(15));
    cdc.setPunctuationInterval(Duration.ofDays(1));

    var deduplication = new ProcessorsProperties.Deduplication();
    deduplication.setEmitInterval(Duration.ofMinutes(20));
    deduplication.setPunctuationInterval(Duration.ofMinutes(1));

    var processorProperties = new ProcessorsProperties();
    processorProperties.setDeduplication(deduplication);
    processorProperties.setExpiration(cdc);

    var keepProperties = new KeepProperties();
    keepProperties.setFields(List.of("/@timestamp", "/id", "/name"));
    var keep = new Keep(keepProperties);

    var filterProperties = new FilterProperties();
    filterProperties.setAnyMatch(Map.of("/address/zipCode", "75001"));
    var filterValuesAnyMatch = new FilterValuesAnyMatch(filterProperties);

    var keyFormattersProperties = new KeyFormattersProperties();
    keyFormattersProperties.setKeyFormatters(Collections.emptyList());

    var databusMetadataProperties = new DatabusMetadataProperties();

    var setDatabusEventLineage = Mockito.mock(SetDatabusEventLineage.class);
    Mockito.when(setDatabusEventLineage.getFunction())
        .thenReturn((UnaryOperator<JsonNode>) (JsonNode node) -> node);

    var mockKeyFormatterComposer = Mockito.mock(KeyFormatterComposer.class);
    Mockito.when(mockKeyFormatterComposer.compose(any())).thenReturn(String::toLowerCase);

    var cdcMetricsReporter = new CdcMetricsReporter();

    var builder = new StreamsBuilder();

    new CdcTopology(
            topicsProperties,
            hash,
            processorProperties,
            keyFormattersProperties,
            databusMetadataProperties,
            setDatabusEventLineage,
            keep,
            filterValuesAnyMatch,
            clock,
            mockKeyFormatterComposer,
            cdcMetricsReporter)
        .process(builder);

    var driver = new TopologyTestDriver(builder.build(), testProperties(), BASE_INSTANT);
    var input =
        driver.createInputTopic(INPUT_TOPIC, STRING_SERDE.serializer(), JSON_NODE_SERDE.serializer());
    var output =
        driver.createOutputTopic(
            OUTPUT_TOPIC, STRING_SERDE.deserializer(), JSON_NODE_SERDE.deserializer());
    KeyValueStore<String, JsonNode> cdcStore = driver.getKeyValueStore(CDC_STORE);

    return new TopologyHarness(driver, input, output, cdcStore);
  }

  private static void initCdcMessageBridgePaths() {
    setStaticField("TIMESTAMP_PATH", "/@timestamp");
    setStaticField("STATUS_PATH", "/cdc/status");
    setStaticField("HASH_PATH", "/cdc/hash");
  }

  private static void setStaticField(String fieldName, String value) {
    try {
      Field field = CdcMessageBridge.class.getDeclaredField(fieldName);
      field.setAccessible(true);
      field.set(null, value);
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException("Failed to initialize CdcMessageBridge." + fieldName, e);
    }
  }

  private static Properties testProperties() {
    var properties = new Properties();
    properties.put(StreamsConfig.APPLICATION_ID_CONFIG, "cdc-topology-test-" + UUID.randomUUID());
    properties.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "dummy:9092");
    return properties;
  }

  private static JsonNode json(String value) throws IOException {
    return OBJECT_MAPPER.readTree(value);
  }

  private record TopologyHarness(
      TopologyTestDriver driver,
      TestInputTopic<String, JsonNode> input,
      TestOutputTopic<String, JsonNode> output,
      KeyValueStore<String, JsonNode> cdcStore)
      implements Closeable {

    private void advance(Duration duration) {
      driver.advanceWallClockTime(duration);
    }

    @Override
    public void close() {
      driver.close();
    }
  }
}
