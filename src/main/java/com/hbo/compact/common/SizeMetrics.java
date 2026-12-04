package com.hbo.compact.common;

import java.util.Map;
import java.util.Objects;
import java.util.stream.Stream;
import lombok.experimental.UtilityClass;
import org.apache.kafka.streams.KeyValue;

@UtilityClass
public class SizeMetrics {
  public static <K, V> int getStoreSizeInBytes(Map<K, V> store) {
    return store.entrySet().stream()
        .map(SizeMetrics::getEntrySizeInBytes)
        .reduce(Integer::sum)
        .orElse(0);
  }

  public static <K, V> int getEntrySizeInBytes(KeyValue<K, V> entry) {
    var key = entry.key;
    var value = entry.value;
    return Stream.of(key, value)
        .filter(Objects::nonNull)
        .map(Object::toString)
        .map(String::length)
        .reduce(0, Integer::sum);
  }

  public static <K, V> int getEntrySizeInBytes(Map.Entry<K, V> entry) {
    var key = entry.getKey();
    var value = entry.getValue();
    return Stream.of(key, value)
        .filter(Objects::nonNull)
        .map(Object::toString)
        .map(String::length)
        .reduce(0, Integer::sum);
  }
}
