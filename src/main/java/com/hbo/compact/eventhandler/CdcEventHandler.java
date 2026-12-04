package com.hbo.compact.eventhandler;

public interface CdcEventHandler<K, V> {

  /**
   * Compare values in order to identify STASIS or UPDATE.
   *
   * @param stored existing value
   * @param processed new value
   * @return true - if there are changes false - if there is no change
   */
  boolean hasChanges(V stored, V processed);

  /**
   * isExpired
   *
   * @param value stored
   * @return true when value is deprecated and should be deleted
   */
  boolean isExpired(V value);

  void onDelete(K key);

  void onInsert(K key, V value);

  void onUpdate(K key, V value);

  void onStasis(K key, V value);

  void onExpire(K key, V value);
}
