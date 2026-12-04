package com.hbo.compact.processor;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.hbo.compact.cdc.CdcMetricsReporter;
import com.hbo.compact.cdc.CdcPaths;
import com.hbo.compact.cdc.ChangeEventType;
import com.hbo.compact.json.Json;
import com.hbo.compact.property.ProcessorsProperties;
import com.hbo.compact.store.CdcState;
import com.hbo.compact.store.TimeIndex;
import java.time.Clock;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueStore;

/**
 * Compare chaque message à l'état connu de sa clé et émet INSERT / UPDATE / DELETE ; expire les
 * clés dont le timestamp dépasse la rétention (EXPIRE).
 *
 * <p>Différences avec la version d'origine (CdcEngine + KafkaCdcEventHandler + KafkaKeyValueStore) :
 *
 * <ul>
 *   <li>le store ne garde que {timestamp, hash, payload binaire} : pas de parsing JSON pour décider ;
 *   <li>plus de {@code store.flush()} à chaque message (Kafka Streams flushe au commit) ;
 *   <li>STASIS n'écrit rien si le message est identique octet pour octet ;
 *   <li>l'expiration lit un index par timestamp au lieu de parcourir tout le store.
 * </ul>
 */
@Slf4j
public class CdcProcessor implements Processor<String, JsonNode, String, JsonNode> {
  private final String storeName;
  private final String indexName;
  private final CdcMetricsReporter reporter;
  private final ProcessorsProperties.Expiration expiration;
  private final Clock clock;
  private final CdcPaths paths;

  private ProcessorContext<String, JsonNode> context;
  private KeyValueStore<String, CdcState> store;
  private TimeIndex expiryIndex;

  public CdcProcessor(
      String storeName,
      String indexName,
      CdcMetricsReporter reporter,
      ProcessorsProperties.Expiration expiration,
      Clock clock,
      CdcPaths paths) {
    this.storeName = storeName;
    this.indexName = indexName;
    this.reporter = reporter;
    this.expiration = expiration;
    this.clock = clock;
    this.paths = paths;
  }

  @Override
  public void init(ProcessorContext<String, JsonNode> context) {
    this.context = context;
    this.store = context.getStateStore(storeName);
    this.expiryIndex = new TimeIndex(context.getStateStore(indexName));
    context.schedule(
        expiration.getPunctuationInterval(), PunctuationType.WALL_CLOCK_TIME, now -> expire());
  }

  @Override
  public void process(Record<String, JsonNode> message) {
    String key = message.key();
    JsonNode value = message.value();
    CdcState stored = store.get(key);
    String incomingHash = value == null ? null : paths.hash().readText(value);

    CdcDecision.decide(stored, value == null, incomingHash)
        .ifPresent(
            type -> {
              apply(type, key, value, stored);
              reporter.increment(type);
            });
  }

  private void apply(ChangeEventType type, String key, JsonNode value, CdcState stored) {
    switch (type) {
      case DELETE -> {
        remove(key, stored);
        emit(key, JsonNodeFactory.instance.objectNode(), type);
        emitTombstone(key);
      }
      case INSERT, UPDATE -> {
        save(key, value, stored);
        emit(key, value, type);
      }
      case STASIS -> save(key, value, stored); // rien n'est émis
      default -> throw new IllegalStateException("unexpected " + type);
    }
  }

  /** Expire les clés dont le timestamp est plus ancien que la rétention. */
  private void expire() {
    long deadline = Instant.now(clock).minus(expiration.getRetention()).toEpochMilli();
    for (var entry : expiryIndex.due(deadline)) {
      CdcState stored = store.get(entry.key());
      expiryIndex.remove(entry.time(), entry.key());
      if (stored == null || stored.timestamp() != entry.time()) {
        continue; // entrée d'index périmée
      }
      store.delete(entry.key());
      emit(entry.key(), Json.fromBytes(stored.payload()), ChangeEventType.EXPIRE);
      emitTombstone(entry.key());
      reporter.increment(ChangeEventType.EXPIRE);
    }
    reporter.reportAndReset();
  }

  /** Écrit le nouvel état ; ne touche pas au store si rien n'a changé (STASIS identique). */
  private void save(String key, JsonNode value, CdcState stored) {
    byte[] payload = Json.toBytes(value);
    if (stored != null && stored.samePayload(payload)) {
      return;
    }
    long timestamp = timestampOf(value);
    store.put(key, new CdcState(timestamp, paths.hash().readText(value), payload));
    long previous = stored == null ? CdcState.NO_TIMESTAMP : stored.timestamp();
    if (previous != timestamp) {
      if (previous != CdcState.NO_TIMESTAMP) expiryIndex.remove(previous, key);
      if (timestamp != CdcState.NO_TIMESTAMP) expiryIndex.add(timestamp, key);
    }
  }

  private void remove(String key, CdcState stored) {
    store.delete(key);
    if (stored.hasTimestamp()) expiryIndex.remove(stored.timestamp(), key);
  }

  /** Ajoute le statut au message (sur place) et l'émet. */
  private void emit(String key, JsonNode value, ChangeEventType type) {
    paths.status().put(value, type.name());
    context.forward(new Record<>(key, value, clock.millis()));
  }

  private void emitTombstone(String key) {
    context.forward(new Record<String, JsonNode>(key, null, clock.millis()));
  }

  private long timestampOf(JsonNode value) {
    String text = paths.timestamp().readText(value);
    if (text == null || text.isBlank()) return CdcState.NO_TIMESTAMP;
    try {
      return Instant.from(DateTimeFormatter.ISO_OFFSET_DATE_TIME.parse(text)).toEpochMilli();
    } catch (DateTimeParseException e) {
      log.warn("Skipping retention check for invalid {} value: {}", paths.timestamp().expression(), text);
      return CdcState.NO_TIMESTAMP;
    }
  }
}
