package com.hbo.compact.processor;

import static com.hbo.compact.cdc.CdcMessageBridge.HASH_PATH;
import static com.hbo.compact.cdc.CdcMessageBridge.STATUS_PATH;
import static com.hbo.compact.cdc.CdcMessageBridge.TIMESTAMP_PATH;
import static com.hbo.compact.common.JsonNodeHashing.withHash;
import static com.hbo.compact.topology.CdcTopology.JSON_NODE_SERDE;
import static com.hbo.compact.topology.CdcTopology.STRING_SERDE;
import static java.time.temporal.ChronoUnit.DAYS;
import static java.time.temporal.ChronoUnit.MINUTES;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.hbo.compact.cdc.CdcMessageBridge;
import com.hbo.compact.cdc.CdcMetricsReporter;
import com.hbo.compact.cdc.ChangeEventType;
import com.hbo.compact.property.ProcessorsProperties;
import java.lang.reflect.Field;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.kafka.streams.processor.Punctuator;
import org.apache.kafka.streams.processor.api.MockProcessorContext;
import org.apache.kafka.streams.processor.api.MockProcessorContext.CapturedForward;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.Stores;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class CdcProcessorTest {

  private static final String TEST_STORE_NAME = "test-store";
  // Valeurs floues dans la vidéo : CLOCK aligné sur les dates du test, TICK_TIME >= CLOCK + 20 jours
  private static final Clock CLOCK =
      Clock.fixed(Instant.parse("2025-06-02T08:00:00Z"), ZoneOffset.UTC);
  private static final Clock TICK_TIME =
      Clock.fixed(Instant.parse("2025-06-23T08:00:00Z"), ZoneOffset.UTC);

  private static final ProcessorsProperties.Expiration expirationProperties =
      new ProcessorsProperties.Expiration();
  private static final CdcMetricsReporter cdcMetricsReporter = new CdcMetricsReporter();

  private CdcProcessor processor;
  private Punctuator punctuator;

  private final KeyValueStore<String, JsonNode> store =
      Stores.keyValueStoreBuilder(
              Stores.inMemoryKeyValueStore(TEST_STORE_NAME), STRING_SERDE, JSON_NODE_SERDE)
          .withLoggingDisabled()
          .build();

  private final MockProcessorContext<String, JsonNode> context = new MockProcessorContext<>();

  @BeforeEach
  void setUp() {
    initCdcMessageBridgePaths();
    cdcMetricsReporter.reportAndReset();
    store.init(context.getStateStoreContext(), store);
    context.addStateStore(store);

    expirationProperties.setRetention(Duration.of(15, DAYS));
    expirationProperties.setPunctuationInterval(Duration.of(1, DAYS));

    processor = new CdcProcessor(TEST_STORE_NAME, cdcMetricsReporter, expirationProperties, CLOCK);
    processor.init(context);

    punctuator = context.scheduledPunctuators().getFirst().getPunctuator();
  }

  @AfterEach
  void tearDown() {
    context.getStateStore(TEST_STORE_NAME).close();
  }

  @Test
  void process_WHEN_inserted_inputs_THEN_produce_all() {
    var nodesSize =
        createTestNodes()
            .map(
                withIndex(
                    (Integer index, JsonNode n) ->
                        new Record<>("KEY_" + index, n, Instant.now().toEpochMilli())))
            .peek(processor::process)
            .toList()
            .size();

    var count =
        context.forwarded().stream()
            .map(CapturedForward::record)
            .peek(
                r -> {
                  assertThat(r.value().at(HASH_PATH).asText()).isNotBlank();
                  assertThat(r.value().at(STATUS_PATH).asText()).isEqualTo("INSERT");
                })
            .toList()
            .size();

    assertThat(count).isEqualTo(10);
    assertThat(store.approximateNumEntries()).isEqualTo(nodesSize);
  }

  @Test
  void process_WHEN_same_input_THEN_update_timestamp() {
    var nodesSize =
        createTestNodes()
            .map(
                withIndex(
                    (Integer index, JsonNode n) ->
                        new Record<>("KEY_" + index, n, Instant.now().toEpochMilli())))
            .peek(processor::process)
            .toList()
            .size();

    context.resetForwards();

    createTestNodes()
        .limit(1)
        .map(ObjectNode.class::cast)
        .peek(n -> n.put("@timestamp", Instant.parse("2025-06-02T12:30:00+02:00").toString()))
        .map(JsonNode.class::cast)
        .map(
            withIndex(
                (Integer index, JsonNode n) ->
                    new Record<>("KEY_" + index, n, Instant.now().toEpochMilli())))
        .forEach(processor::process);

    var count = context.forwarded().stream().map(CapturedForward::record).toList().size();

    assertThat(count).isEqualTo(0);
    assertThat(store.get("KEY_0").at(TIMESTAMP_PATH).asText()).isEqualTo("2025-06-02T10:30:00Z");
    assertThat(store.approximateNumEntries()).isEqualTo(nodesSize);
  }

  @Test
  void process_WHEN_some_changes_THEN_replace_existing_records_by_new_records() {
    var changedRecordsCount = 5;

    createTestNodes()
        .map(
            withIndex(
                (Integer index, JsonNode n) ->
                    new Record<>("KEY_" + index, n, Instant.now().toEpochMilli())))
        .forEach(processor::process);

    context.resetForwards();

    createTestNodes()
        .sequential()
        .map(
            withIndex(
                (Integer index, JsonNode n) -> {
                  ((ObjectNode) n).withObject("/user").put("name", "NEW_NAME_" + index);
                  return n;
                }))
        .map(withHash(List.of(), List.of()))
        .map(
            withIndex(
                (Integer index, JsonNode n) ->
                    new Record<>("KEY_" + index, n, Instant.now().toEpochMilli())))
        .limit(changedRecordsCount)
        .forEach(processor::process);

    var count =
        context.forwarded().stream()
            .map(CapturedForward::record)
            .peek(
                r -> {
                  assertThat(r.value().at(HASH_PATH).asText()).isNotBlank();
                  assertThat(r.value().at(STATUS_PATH).asText()).isEqualTo("UPDATE");
                })
            .toList()
            .size();

    assertThat(count).isEqualTo(changedRecordsCount);
    assertThat(store.approximateNumEntries()).isEqualTo(10L);
  }

  @Test
  void process_WHEN_over_retention_THEN_delete() {
    var nodesSize =
        createTestNodes()
            .peek(
                n -> {
                  String oldDate = OffsetDateTime.now(CLOCK).minusDays(20).toString();
                  ((ObjectNode) n).put("@timestamp", oldDate);
                })
            .map(
                withIndex(
                    (Integer index, JsonNode n) ->
                        new Record<>("KEY_" + index, n, Instant.now(CLOCK).toEpochMilli())))
            .peek(r -> store.put(r.key(), r.value()))
            .toList()
            .size();

    punctuator.punctuate(TICK_TIME.millis());

    var deletedCount =
        context.forwarded().stream()
            .map(CapturedForward::record)
            .filter(r -> r.value() != null)
            .map(Record::value)
            .map(v -> v.at(STATUS_PATH))
            .map(JsonNode::asText)
            .filter(ChangeEventType.EXPIRE.name()::equals)
            .count();

    var tombstoneCount =
        context.forwarded().stream()
            .map(CapturedForward::record)
            .filter(r -> r.value() == null)
            .count();

    assertThat(deletedCount).isEqualTo(nodesSize);
    assertThat(tombstoneCount).isEqualTo(nodesSize);
    assertThat(store.approximateNumEntries()).isEqualTo(0L);
  }

  private static Stream<JsonNode> createTestNodes() {
    return IntStream.range(0, 10)
        .boxed()
        .map(
            index -> {
              var node = JsonNodeFactory.instance.objectNode();
              node.put("@timestamp", Instant.now(CLOCK).plus(index, MINUTES).toString());
              node.withObject("/user")
                  .put("name", "USER_" + index)
                  .put("uid", "USER_ID_" + index)
                  .withObject("/address")
                  .put("line", index + " Av. Gustave Eiffel")
                  .put("country", "FRANCE")
                  .put("city", "PARIS")
                  .put("zipcode", "75007");
              return node;
            })
        .map(JsonNode.class::cast)
        .map(withHash(List.of(), List.of()));
  }

  private static <T, V> Function<T, V> withIndex(BiFunction<Integer, T, V> biFunction) {
    var atomicInteger = new AtomicInteger(0);
    return t -> biFunction.apply(atomicInteger.getAndIncrement(), t);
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
}
