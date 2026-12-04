package com.hbo.compact.store;

import java.util.function.BiConsumer;

public interface CdcStore<K, V> {

  boolean isEmpty();

  int size();

  long sizeInBytes();

  void put(K key, V value);

  void putIfAbsent(K key, V value);

  void delete(K key);

  V get(K key);

  void forEach(BiConsumer<K, V> biConsumer);

  void clear();

  void flush();
}
