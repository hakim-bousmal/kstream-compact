package com.hbo.compact.eventhandler;

import static com.hbo.compact.cdc.CdcMessageBridge.getHashFromNode;
import static com.hbo.compact.cdc.CdcMessageBridge.updateStatus;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.hbo.compact.cdc.CdcMessageBridge;
import com.hbo.compact.cdc.ChangeEventType;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.TemporalAccessor;
import java.time.temporal.TemporalAmount;
import java.util.Objects;
import java.util.Optional;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;

@Slf4j
public class KafkaCdcEventHandler implements CdcEventHandler<String, JsonNode> {
  private final ProcessorContext<String, JsonNode> context;
  private final Clock clock;
  private final Duration retention;

  public KafkaCdcEventHandler(
      ProcessorContext<String, JsonNode> context, Clock clock, Duration retention) {
    this.context = context;
    this.clock = clock;
    this.retention = retention;
  }

  @Override
  public boolean hasChanges(JsonNode stored, JsonNode processed) {
    var storedHash = getHashFromNode(stored);
    var processedHash = getHashFromNode(processed);
    return !Objects.equals(storedHash, processedHash);
  }

  @Override
  public boolean isExpired(JsonNode value) {
    return Optional.ofNullable(value)
        .flatMap(CdcMessageBridge::extractTimestamp)
        .filter(timestamp -> isOlderThan(timestamp, retention, clock))
        .isPresent();
  }

  @Override
  public void onDelete(String key) {
    forward(key, JsonNodeFactory.instance.objectNode(), ChangeEventType.DELETE);
    forwardTombstone(key);
  }

  @Override
  public void onInsert(String key, JsonNode value) {
    forward(key, value, ChangeEventType.INSERT);
  }

  @Override
  public void onUpdate(String key, JsonNode value) {
    forward(key, value, ChangeEventType.UPDATE);
  }

  @Override
  public void onStasis(String key, JsonNode value) {}

  @Override
  public void onExpire(String key, JsonNode value) {
    forward(key, value, ChangeEventType.EXPIRE);
    forwardTombstone(key);
  }

  private void forward(String key, JsonNode value, ChangeEventType type) {
    var forwardedValue = updateStatus(type).apply(value);
    context.forward(new Record<>(key, forwardedValue, clock.millis()));
  }

  private void forwardTombstone(String key) {
    context.forward(new Record<String, JsonNode>(key, null, clock.millis()));
  }

  private static boolean isOlderThan(
      TemporalAccessor timestamp, TemporalAmount amountToSubstract, Clock clock) {
    var deadline = Instant.now(clock).minus(amountToSubstract).toEpochMilli();
    var msgEpoMilli = Instant.from(timestamp).toEpochMilli();
    return msgEpoMilli <= deadline;
  }
}
