package com.hbo.compact.store;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Objects;
import org.apache.kafka.common.serialization.Serde;

/**
 * Valeur en attente dans le deduplication-store : la dernière version reçue (ou une suppression)
 * et l'instant où elle pourra être émise.
 *
 * <p>Format binaire compact (au lieu de l'ancien JSON via JsonSerde et réflexion) ; le payload
 * reste en octets et n'est parsé qu'au moment de l'émission.
 *
 * @param emitAt epoch ms à partir duquel la valeur peut être émise
 * @param payload message en attente sérialisé, ou null pour une suppression (tombstone)
 */
public record PendingState(long emitAt, byte[] payload) {

  public static final Serde<PendingState> SERDE =
      BinarySerde.of(PendingState::encode, PendingState::decode);

  public boolean isTombstone() {
    return payload == null;
  }

  private static byte[] encode(PendingState s) {
    int length = s.payload == null ? 0 : s.payload.length;
    var buffer = ByteBuffer.allocate(Long.BYTES + 1 + length).putLong(s.emitAt);
    buffer.put((byte) (s.payload == null ? 1 : 0));
    if (s.payload != null) buffer.put(s.payload);
    return buffer.array();
  }

  private static PendingState decode(byte[] bytes) {
    var buffer = ByteBuffer.wrap(bytes);
    long emitAt = buffer.getLong();
    boolean tombstone = buffer.get() == 1;
    return new PendingState(
        emitAt, tombstone ? null : Arrays.copyOfRange(bytes, buffer.position(), bytes.length));
  }

  @Override
  public boolean equals(Object o) {
    return o instanceof PendingState s && emitAt == s.emitAt && Arrays.equals(payload, s.payload);
  }

  @Override
  public int hashCode() {
    return Objects.hash(emitAt, Arrays.hashCode(payload));
  }

  @Override
  public String toString() {
    return "PendingState[emitAt=" + emitAt + ", " + (isTombstone() ? "tombstone" : payload.length + "B") + "]";
  }
}
