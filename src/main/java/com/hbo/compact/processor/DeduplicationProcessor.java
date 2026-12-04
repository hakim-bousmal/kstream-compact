package com.hbo.compact.processor;

import com.fasterxml.jackson.databind.JsonNode;
import com.hbo.compact.json.Json;
import com.hbo.compact.property.ProcessorsProperties;
import com.hbo.compact.store.PendingState;
import com.hbo.compact.store.TimeIndex;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueStore;

/**
 * Absorbe les rafales : pour une clé, seule la dernière valeur reçue est émise, au plus une fois
 * par emitInterval (fenêtre fixe qui démarre à la première valeur reçue).
 *
 * <p>La ponctuation lit un index par échéance ({@link TimeIndex}) : elle ne touche que les clés à
 * émettre, alors que la version d'origine désérialisait tout le store toutes les 5 minutes.
 */
@Slf4j
public class DeduplicationProcessor implements Processor<String, JsonNode, String, JsonNode> {
  private final String storeName;
  private final String indexName;
  private final ProcessorsProperties.Deduplication properties;
  private final long emitIntervalMillis;

  private ProcessorContext<String, JsonNode> context;
  private KeyValueStore<String, PendingState> store;
  private TimeIndex emitIndex;

  public DeduplicationProcessor(
      String storeName, String indexName, ProcessorsProperties.Deduplication properties) {
    this.storeName = storeName;
    this.indexName = indexName;
    this.properties = properties;
    this.emitIntervalMillis = properties.getEmitInterval().toMillis();
  }

  @Override
  public void init(ProcessorContext<String, JsonNode> context) {
    this.context = context;
    this.store = context.getStateStore(storeName);
    this.emitIndex = new TimeIndex(context.getStateStore(indexName));
    context.schedule(properties.getPunctuationInterval(), PunctuationType.WALL_CLOCK_TIME, this::emitDue);
  }

  @Override
  public void process(Record<String, JsonNode> message) {
    String key = message.key();
    byte[] payload = message.value() == null ? null : Json.toBytes(message.value());
    PendingState pending = store.get(key);
    if (pending == null) {
      long emitAt = context.currentSystemTimeMs() + emitIntervalMillis;
      emitIndex.add(emitAt, key);
      store.put(key, new PendingState(emitAt, payload));
    } else {
      // la fenêtre reste celle ouverte par la première valeur
      store.put(key, new PendingState(pending.emitAt(), payload));
    }
  }

  private void emitDue(long now) {
    int count = 0;
    for (var entry : emitIndex.due(now)) {
      emitIndex.remove(entry.time(), entry.key());
      PendingState pending = store.get(entry.key());
      if (pending == null || pending.emitAt() != entry.time()) {
        continue; // entrée d'index périmée
      }
      store.delete(entry.key());
      JsonNode value = pending.isTombstone() ? null : Json.fromBytes(pending.payload());
      context.forward(new Record<>(entry.key(), value, now));
      count++;
    }
    if (count != 0) {
      log.info("Forwarded deduplicated records {}", count);
    }
  }
}
