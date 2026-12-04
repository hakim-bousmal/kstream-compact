package com.hbo.compact.processor;

import com.fasterxml.jackson.databind.JsonNode;
import com.hbo.compact.property.ProcessorsProperties;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.*;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueStore;

@Slf4j
public class DeduplicationProcessor implements Processor<String, JsonNode, String, JsonNode> {
  private final String storeName;
  private final ProcessorsProperties.Deduplication deduplicationProperties;
  private KeyValueStore<String, DeduplicationState<JsonNode>> store;
  private ProcessorContext<String, JsonNode> context;
  private final long emitIntervalMillis;

  public DeduplicationProcessor(
      String storeName, ProcessorsProperties.Deduplication deduplicationProperties) {
    this.storeName = storeName;
    this.deduplicationProperties = deduplicationProperties;
    this.emitIntervalMillis = deduplicationProperties.getEmitInterval().toMillis();
  }

  @Override
  public void init(ProcessorContext<String, JsonNode> context) {
    Processor.super.init(context);
    this.context = context;
    this.store = context.getStateStore(storeName);

    context.schedule(
        deduplicationProperties.getPunctuationInterval(),
        PunctuationType.WALL_CLOCK_TIME,
        now -> {
          var count = new AtomicInteger(0);

          try (var iterator = store.all()) {
            while (iterator.hasNext()) {
              var kv = iterator.next();
              var state = kv.value;

              if (state == null || now < state.getNextEmitAt()) {
                continue;
              }

              if (state.hasPendingValue()) {
                context.forward(new Record<>(kv.key, state.getPendingValue(), now));
                store.delete(kv.key);
                count.incrementAndGet();
                continue;
              }

              if (state.isPendingTombstone()) {
                context.forward(new Record<String, JsonNode>(kv.key, null, now));
                count.incrementAndGet();
                store.delete(kv.key);
              }
            }
          }

          if (count.get() != 0) {
            log.info("Forwarded deduplicated records {}", count.getAndSet(0));
          }

          store.flush();
        });
  }

  @Override
  public void process(Record<String, JsonNode> record) {
    var key = record.key();
    var now = context.currentSystemTimeMs();
    var state = store.get(key);

    if (record.value() == null) {
      var nextEmitAt = state == null ? now + emitIntervalMillis : state.getNextEmitAt();
      store.put(key, DeduplicationState.pendingTombstone(nextEmitAt));
      return;
    }

    if (state == null) {
      store.put(key, DeduplicationState.pending(record.value(), now + emitIntervalMillis));
      return;
    }

    if (state.hasPendingValue() || state.isPendingTombstone()) {
      store.put(key, DeduplicationState.pending(record.value(), state.getNextEmitAt()));
      return;
    }

    store.put(key, DeduplicationState.pending(record.value(), now + emitIntervalMillis));
  }

  @Override
  public void close() {
    Processor.super.close();
  }

  @Getter
  @Setter
  @NoArgsConstructor
  @AllArgsConstructor
  public static class DeduplicationState<T> {
    private T pendingValue;
    private long nextEmitAt;
    private boolean pendingTombstone;

    public boolean hasPendingValue() {
      if (pendingValue == null) {
        return false;
      }

      if (pendingValue instanceof JsonNode jsonNode) {
        return !jsonNode.isNull() && !jsonNode.isMissingNode();
      }

      return true;
    }

    public static <T> DeduplicationState<T> pending(T value, long nextEmitAt) {
      return new DeduplicationState<>(value, nextEmitAt, false);
    }

    public static <T> DeduplicationState<T> pendingTombstone(long nextEmitAt) {
      return new DeduplicationState<>(null, nextEmitAt, true);
    }
  }
}
