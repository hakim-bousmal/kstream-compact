package com.hbo.compact.benchmark;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.charset.StandardCharsets;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.Map;

/**
 * Empreinte de la sortie : indépendante de l'ordre entre clés (partitions, threads), mais sensible
 * à l'ordre des messages d'une même clé et à leur contenu exact. Deux implémentations qui
 * produisent la même empreinte produisent le même résultat.
 */
final class OutputDigest {
  enum Status {
    INSERT,
    UPDATE,
    DELETE,
    EXPIRE,
    TOMBSTONE,
    OTHER
  }

  private final Map<String, Long> perKey = new HashMap<>();
  private final EnumMap<Status, Long> counts = new EnumMap<>(Status.class);
  private long total;

  synchronized void accept(String key, JsonNode value) {
    String text = value == null ? "<tombstone>" : value.toString();
    perKey.merge(key, fnv(text), (a, b) -> a * 0x100000001B3L ^ b);
    counts.merge(status(value), 1L, Long::sum);
    total++;
  }

  synchronized long total() {
    return total;
  }

  synchronized EnumMap<Status, Long> snapshot() {
    return new EnumMap<>(counts);
  }

  synchronized Map<Status, Long> diff(EnumMap<Status, Long> before) {
    var d = new EnumMap<Status, Long>(Status.class);
    counts.forEach(
        (k, v) -> {
          long delta = v - before.getOrDefault(k, 0L);
          if (delta != 0) d.put(k, delta);
        });
    return d;
  }

  synchronized String fingerprint() {
    long sum = 0;
    for (var e : perKey.entrySet()) {
      sum += mix(fnv(e.getKey()) ^ e.getValue());
    }
    return Long.toHexString(sum);
  }

  private static Status status(JsonNode value) {
    if (value == null) return Status.TOMBSTONE;
    try {
      return Status.valueOf(value.at("/cdc/status").asText(""));
    } catch (IllegalArgumentException e) {
      return Status.OTHER;
    }
  }

  private static long fnv(String s) {
    long h = 0xcbf29ce484222325L;
    for (byte b : s.getBytes(StandardCharsets.UTF_8)) {
      h ^= b;
      h *= 0x100000001B3L;
    }
    return h;
  }

  private static long mix(long z) {
    z = (z ^ (z >>> 33)) * 0xff51afd7ed558ccdL;
    z = (z ^ (z >>> 33)) * 0xc4ceb9fe1a85ec53L;
    return z ^ (z >>> 33);
  }
}
