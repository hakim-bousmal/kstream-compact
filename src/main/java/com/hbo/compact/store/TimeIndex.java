package com.hbo.compact.store;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.state.KeyValueStore;

/**
 * Index "échéance -> clé" stocké dans un state store RocksDB trié.
 *
 * <p>Clé d'index = 8 octets d'échéance (ordre signé préservé) + clé métier en UTF-8. Les
 * ponctuations lisent seulement les entrées échues avec un {@code range}, au lieu de parcourir et
 * désérialiser tout le store comme dans la version d'origine.
 */
public final class TimeIndex {
  private static final byte[] EMPTY = new byte[0];

  private final KeyValueStore<Bytes, byte[]> store;

  public TimeIndex(KeyValueStore<Bytes, byte[]> store) {
    this.store = store;
  }

  public record Entry(long time, String key) {}

  public void add(long time, String key) {
    store.put(encode(time, key), EMPTY);
  }

  public void remove(long time, String key) {
    store.delete(encode(time, key));
  }

  /** Entrées dont l'échéance est inférieure ou égale à {@code upTo}, par échéance croissante. */
  public List<Entry> due(long upTo) {
    var result = new ArrayList<Entry>();
    var to = upTo == Long.MAX_VALUE ? encode(upTo, "￿") : encode(upTo + 1, "");
    try (var iterator = store.range(encode(Long.MIN_VALUE, ""), to)) {
      while (iterator.hasNext()) {
        var entry = decode(iterator.next().key);
        if (entry.time() <= upTo) result.add(entry);
      }
    }
    return result;
  }

  static Bytes encode(long time, String key) {
    byte[] k = key.getBytes(StandardCharsets.UTF_8);
    return Bytes.wrap(
        ByteBuffer.allocate(Long.BYTES + k.length).putLong(time ^ Long.MIN_VALUE).put(k).array());
  }

  static Entry decode(Bytes bytes) {
    var buffer = ByteBuffer.wrap(bytes.get());
    long time = buffer.getLong() ^ Long.MIN_VALUE;
    byte[] k = new byte[buffer.remaining()];
    buffer.get(k);
    return new Entry(time, new String(k, StandardCharsets.UTF_8));
  }
}
