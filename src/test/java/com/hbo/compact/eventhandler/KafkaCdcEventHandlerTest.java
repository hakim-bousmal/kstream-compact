package com.hbo.compact.eventhandler;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.hbo.compact.cdc.CdcMessageBridge;
import com.hbo.compact.cdc.ChangeEventType;
import java.io.File;
import java.lang.reflect.Field;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.streams.StreamsMetrics;
import org.apache.kafka.streams.processor.Cancellable;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.Punctuator;
import org.apache.kafka.streams.processor.StateStore;
import org.apache.kafka.streams.processor.TaskId;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.processor.api.RecordMetadata;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class KafkaCdcEventHandlerTest {

  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
  private static final Clock CLOCK =
      Clock.fixed(Instant.parse("2026-03-31T08:00:00Z"), ZoneOffset.UTC);

  @BeforeAll
  static void initCdcMessageBridgePaths() {
    setStaticField("TIMESTAMP_PATH", "/@timestamp");
    setStaticField("STATUS_PATH", "/cdc/status");
    setStaticField("HASH_PATH", "/cdc/hash");
  }

  @Test
  void isExpired_should_skip_malformed_timestamp_and_keep_processing() throws Exception {
    var context = new RecordingProcessorContext();
    var handler = new KafkaCdcEventHandler(context, CLOCK, Duration.ofDays(15));

    var malformed = json("{\"@timestamp\":\"not-a-date\",\"id\":1}");
    var expired = json("{\"@timestamp\":\"2026-03-01T00:00:00Z\",\"id\":2}");

    assertThat(handler.isExpired(malformed)).isFalse();
    assertThat(handler.isExpired(expired)).isTrue();
    assertThat(context.forwarded()).isEmpty();
  }

  @Test
  void onDelete_should_forward_delete_event_then_tombstone() {
    var context = new RecordingProcessorContext();
    var handler = new KafkaCdcEventHandler(context, CLOCK, Duration.ofDays(15));

    handler.onDelete("expired");

    assertThat(context.forwarded()).hasSize(2);

    var deleteEvent = context.forwarded().getFirst();
    assertThat(deleteEvent.key()).isEqualTo("expired");
    assertThat(deleteEvent.timestamp()).isEqualTo(CLOCK.millis());
    assertThat(deleteEvent.value()).isNotNull();
    assertThat(deleteEvent.value().isObject()).isTrue();
    assertThat(deleteEvent.value().at("/cdc/status").textValue())
        .isEqualTo(ChangeEventType.DELETE.name());

    var tombstone = context.forwarded().get(1);
    assertThat(tombstone.key()).isEqualTo("expired");
    assertThat(tombstone.timestamp()).isEqualTo(CLOCK.millis());
    assertThat(tombstone.value()).isNull();
  }

  private static JsonNode json(String value) throws Exception {
    return OBJECT_MAPPER.readTree(value);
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

  private static final class RecordingProcessorContext
      implements ProcessorContext<String, JsonNode> {
    private final List<Record<String, JsonNode>> forwarded = new ArrayList<>();

    List<Record<String, JsonNode>> forwarded() {
      return forwarded;
    }

    @Override
    public <K extends String, V extends JsonNode> void forward(Record<K, V> record) {
      forwarded.add(
          new Record<>(record.key(), record.value(), record.timestamp(), record.headers()));
    }

    @Override
    public <K extends String, V extends JsonNode> void forward(
        Record<K, V> record, String childName) {
      forward(record);
    }

    @Override
    public String applicationId() {
      throw new UnsupportedOperationException();
    }

    @Override
    public TaskId taskId() {
      throw new UnsupportedOperationException();
    }

    @Override
    public Optional<RecordMetadata> recordMetadata() {
      throw new UnsupportedOperationException();
    }

    @Override
    public Serde<?> keySerde() {
      throw new UnsupportedOperationException();
    }

    @Override
    public Serde<?> valueSerde() {
      throw new UnsupportedOperationException();
    }

    @Override
    public File stateDir() {
      throw new UnsupportedOperationException();
    }

    @Override
    public StreamsMetrics metrics() {
      throw new UnsupportedOperationException();
    }

    @Override
    public <S extends StateStore> S getStateStore(String name) {
      throw new UnsupportedOperationException();
    }

    @Override
    public Cancellable schedule(Duration interval, PunctuationType type, Punctuator callback) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void commit() {}

    @Override
    public Map<String, Object> appConfigs() {
      return Map.of();
    }

    @Override
    public Map<String, Object> appConfigsWithPrefix(String prefix) {
      return Map.of();
    }

    @Override
    public long currentSystemTimeMs() {
      return CLOCK.millis();
    }

    @Override
    public long currentStreamTimeMs() {
      return CLOCK.millis();
    }
  }
}
