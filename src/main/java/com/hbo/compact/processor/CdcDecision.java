package com.hbo.compact.processor;

import com.hbo.compact.cdc.ChangeEventType;
import com.hbo.compact.store.CdcState;
import java.util.Objects;
import java.util.Optional;

/**
 * Règle métier du CDC, sans Kafka ni effet de bord : quel événement produit l'arrivée d'une
 * valeur, compte tenu de l'état connu ?
 *
 * <pre>
 * valeur absente (tombstone) : clé inconnue -> rien ; sinon DELETE
 * valeur présente            : clé inconnue -> INSERT ; empreinte différente -> UPDATE ; sinon STASIS
 * </pre>
 */
public final class CdcDecision {
  private CdcDecision() {}

  public static Optional<ChangeEventType> decide(CdcState stored, boolean tombstone, String incomingHash) {
    if (tombstone) {
      return stored == null ? Optional.empty() : Optional.of(ChangeEventType.DELETE);
    }
    if (stored == null) {
      return Optional.of(ChangeEventType.INSERT);
    }
    return Optional.of(
        Objects.equals(stored.hash(), incomingHash) ? ChangeEventType.STASIS : ChangeEventType.UPDATE);
  }
}
