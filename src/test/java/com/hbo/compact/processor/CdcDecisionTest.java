package com.hbo.compact.processor;

import static com.hbo.compact.cdc.ChangeEventType.DELETE;
import static com.hbo.compact.cdc.ChangeEventType.INSERT;
import static com.hbo.compact.cdc.ChangeEventType.STASIS;
import static com.hbo.compact.cdc.ChangeEventType.UPDATE;
import static org.assertj.core.api.Assertions.assertThat;

import com.hbo.compact.store.CdcState;
import org.junit.jupiter.api.Test;

class CdcDecisionTest {
  private static final CdcState KNOWN = new CdcState(0L, "H1", new byte[] {1});

  @Test
  void unknown_key() {
    assertThat(CdcDecision.decide(null, false, "H1")).contains(INSERT);
    assertThat(CdcDecision.decide(null, true, null)).isEmpty();
  }

  @Test
  void known_key() {
    assertThat(CdcDecision.decide(KNOWN, false, "H1")).contains(STASIS);
    assertThat(CdcDecision.decide(KNOWN, false, "H2")).contains(UPDATE);
    assertThat(CdcDecision.decide(KNOWN, true, null)).contains(DELETE);
  }
}