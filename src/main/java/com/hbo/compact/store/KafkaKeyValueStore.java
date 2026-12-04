package com.hbo.compact.store;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.Objects;
import java.util.function.BiConsumer;
import java.util.stream.Stream;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;

public class KafkaKeyValueStore implements CdcStore<String, JsonNode> {

  private final KeyValueStore<String, JsonNode> store;

  public KafkaKeyValueStore(KeyValueStore<String, JsonNode> store) {
    this.store = store;
  }

  @Override
  public boolean isEmpty() {
    try (var iterator = store.all()) {
      return !iterator.hasNext();
    }
  }

  @Override
  public int size() {
    return Math.toIntExact(store.approximateNumEntries());
  }

  @Override
  public long sizeInBytes() {
    var sum = 0L;
    try (KeyValueIterator<String, JsonNode> iterator = store.all()) {
      while (iterator.hasNext()) {
        KeyValue<String, JsonNode> kv = iterator.next();
        sum += getEntrySizeInBytes(kv.key, kv.value);
      }
    }
    return sum;
  }

  @Override
  public void put(String key, JsonNode value) {
    store.put(key, value);
  }

  @Override
  public void putIfAbsent(String key, JsonNode value) {
    store.putIfAbsent(key, value);
  }

  @Override
  public void delete(String key) {
    store.delete(key);
  }

  @Override
  public JsonNode get(String key) {
    return store.get(key);
  }

  @Override
  public void forEach(BiConsumer<String, JsonNode> biConsumer) {
    try (KeyValueIterator<String, JsonNode> iterator = store.all()) {
      while (iterator.hasNext()) {
        KeyValue<String, JsonNode> kv = iterator.next();
        biConsumer.accept(kv.key, kv.value);
      }
    }
  }

  @Override
  public void clear() {
    try (var iterator = store.all()) {
      while (iterator.hasNext()) {
        var entry = iterator.next();
        store.delete(entry.key);
      }
    }
  }

  @Override
  public void flush() {
    store.flush();
  }

  private static <K, V> int getEntrySizeInBytes(K key, V value) {
    return Stream.of(key, value)
        .filter(Objects::nonNull)
        .map(Object::toString)
        .map(String::length)
        .reduce(0, Integer::sum);
  }
}
