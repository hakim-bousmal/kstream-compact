package com.hbo.compact.store;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class StoreSerdeTest {

  @Test
  void cdc_state_round_trip() {
    var state = new CdcState(1_700_000_000_000L, "ABC", "{\"a\":1}".getBytes(StandardCharsets.UTF_8));
    CdcState back = roundTrip(state);
    assertThat(back.timestamp()).isEqualTo(state.timestamp());
    assertThat(back.hash()).isEqualTo("ABC");
    assertThat(back.samePayload(state.payload())).isTrue();
  }

  @Test
  void cdc_state_without_hash_nor_timestamp() {
    CdcState back = roundTrip(new CdcState(CdcState.NO_TIMESTAMP, null, new byte[0]));
    assertThat(back.hash()).isNull();
    assertThat(back.hasTimestamp()).isFalse();
  }

  @Test
  void pending_state_round_trip_including_tombstone() {
    var serde = PendingState.SERDE;
    PendingState v =
        serde.deserializer().deserialize("t", serde.serializer().serialize("t", new PendingState(42L, new byte[] {1})));
    PendingState t =
        serde.deserializer().deserialize("t", serde.serializer().serialize("t", new PendingState(43L, null)));
    assertThat(v.emitAt()).isEqualTo(42L);
    assertThat(v.isTombstone()).isFalse();
    assertThat(t.emitAt()).isEqualTo(43L);
    assertThat(t.isTombstone()).isTrue();
  }

  private static CdcState roundTrip(CdcState state) {
    return CdcState.SERDE.deserializer().deserialize("t", CdcState.SERDE.serializer().serialize("t", state));
  }
}
