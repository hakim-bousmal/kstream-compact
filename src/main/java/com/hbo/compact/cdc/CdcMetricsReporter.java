package com.hbo.compact.cdc;

import java.util.Arrays;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

@Component
@Slf4j
public class CdcMetricsReporter {
  private final ConcurrentHashMap<ChangeEventType, AtomicInteger> counterMap;

  public CdcMetricsReporter() {
    counterMap = new ConcurrentHashMap<>();
    Arrays.stream(ChangeEventType.values())
        .forEach(type -> counterMap.put(type, new AtomicInteger(0)));
  }

  public void increment(ChangeEventType type) {
    counterMap.get(type).incrementAndGet();
  }

  public void reportAndReset() {
    counterMap.entrySet().stream()
        .filter(entry -> entry.getValue().get() != 0)
        .forEach(
            (entry -> {
              var type = entry.getKey();
              var atomicInteger = entry.getValue();
              log.info("Forwarded {} records : {}", type.name(), atomicInteger.getAndSet(0));
            }));
  }
}
