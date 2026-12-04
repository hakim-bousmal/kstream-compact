package com.hbo.compact.store;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Objects;
import org.apache.kafka.common.serialization.Serde;

/**
 * Dernier état connu d'une clé dans le cdc-store.
 *
 * <p>Le hash et le timestamp sont lisibles sans parser le JSON : comparer deux versions ou
 * décider d'une expiration ne coûte plus de désérialisation. Le payload (JSON en octets) n'est
 * relu que pour émettre un EXPIRE.
 *
 * @param timestamp epoch ms du champ logs.paths.timestamp, ou {@link #NO_TIMESTAMP}
 * @param hash empreinte métier (logs.paths.hash), peut être null
 * @param payload message stocké, sérialisé
 */
public record CdcState(long timestamp, String hash, byte[] payload) {
  public static final long NO_TIMESTAMP = Long.MIN_VALUE;

  public static final Serde<CdcState> SERDE = BinarySerde.of(CdcState::encode, CdcState::decode);

  public boolean hasTimestamp() {
    return timestamp != NO_TIMESTAMP;
  }

  public boolean samePayload(byte[] other) {
    return Arrays.equals(payload, other);
  }

  private static byte[] encode(CdcState s) {
    byte[] h = s.hash == null ? null : s.hash.getBytes(StandardCharsets.UTF_8);
    int hashLength = h == null ? -1 : h.length;
    var buffer =
        ByteBuffer.allocate(Long.BYTES + Integer.BYTES + Math.max(0, hashLength) + s.payload.length);
    buffer.putLong(s.timestamp).putInt(hashLength);
    if (h != null) buffer.put(h);
    return buffer.put(s.payload).array();
  }

  private static CdcState decode(byte[] bytes) {
    var buffer = ByteBuffer.wrap(bytes);
    long timestamp = buffer.getLong();
    int hashLength = buffer.getInt();
    String hash = null;
    if (hashLength >= 0) {
      hash = new String(bytes, buffer.position(), hashLength, StandardCharsets.UTF_8);
      buffer.position(buffer.position() + hashLength);
    }
    byte[] payload = Arrays.copyOfRange(bytes, buffer.position(), bytes.length);
    return new CdcState(timestamp, hash, payload);
  }

  @Override
  public boolean equals(Object o) {
    return o instanceof CdcState s
        && timestamp == s.timestamp
        && Objects.equals(hash, s.hash)
        && Arrays.equals(payload, s.payload);
  }

  @Override
  public int hashCode() {
    return Objects.hash(timestamp, hash, Arrays.hashCode(payload));
  }

  @Override
  public String toString() {
    return "CdcState[timestamp=" + timestamp + ", hash=" + hash + ", payload=" + payload.length + "B]";
  }
}
