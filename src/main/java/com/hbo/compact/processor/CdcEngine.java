package com.hbo.compact.processor;

import com.hbo.compact.cdc.ChangeEventType;
import com.hbo.compact.eventhandler.CdcEventHandler;
import com.hbo.compact.store.CdcStore;
import java.util.Optional;
import java.util.function.BiConsumer;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class CdcEngine<K, V> {
  private final CdcStore<K, V> store;
  private final CdcEventHandler<K, V> cdcEventHandler;

  public CdcEngine(CdcStore<K, V> store, CdcEventHandler<K, V> cdcEventHandler) {
    this.store = store;
    this.cdcEventHandler = cdcEventHandler;
  }

  public Optional<ChangeEventType> handleEvent(K key, V value) {
    ChangeEventType eventType;

    // EXPIRE
    if (value == null) {
      if (store.get(key) == null) {
        return Optional.empty();
      }

      store.delete(key);
      cdcEventHandler.onDelete(key);
      eventType = ChangeEventType.DELETE;
    }

    // INSERT, UPDATE AND STASIS
    else {
      var storeEntry = store.get(key);

      // INSERT
      if (storeEntry == null) {
        store.putIfAbsent(key, value);
        cdcEventHandler.onInsert(key, value);
        eventType = ChangeEventType.INSERT;
      }

      // UPDATE and STASIS
      else {
        // UPDATE
        if (cdcEventHandler.hasChanges(value, storeEntry)) {
          store.put(key, value);
          cdcEventHandler.onUpdate(key, value);
          eventType = ChangeEventType.UPDATE;
        }

        // STASIS
        else {
          store.put(key, value);
          cdcEventHandler.onStasis(key, value);
          eventType = ChangeEventType.STASIS;
        }
      }
    }
    store.flush();
    return Optional.of(eventType);
  }

  public void deleteExpired() {
    deleteExpired((k, v) -> {});
  }

  public void deleteExpired(BiConsumer<K, V> biConsumer) {
    store.forEach(
        (k, v) -> {
          if (cdcEventHandler.isExpired(v)) {
            store.delete(k);
            cdcEventHandler.onExpire(k, v);
            biConsumer.accept(k, v);
          }
        });
  }
}
