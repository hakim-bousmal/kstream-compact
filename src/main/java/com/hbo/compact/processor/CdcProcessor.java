package com.hbo.compact.processor;

import com.fasterxml.jackson.databind.JsonNode;
import com.hbo.compact.cdc.CdcMetricsReporter;
import com.hbo.compact.cdc.ChangeEventType;
import com.hbo.compact.eventhandler.KafkaCdcEventHandler;
import com.hbo.compact.property.ProcessorsProperties;
import com.hbo.compact.store.KafkaKeyValueStore;
import java.time.Clock;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;

@Slf4j
@RequiredArgsConstructor
public class CdcProcessor implements Processor<String, JsonNode, String, JsonNode> {
  private final String storeName;
  private final CdcMetricsReporter reporter;
  private final ProcessorsProperties.Expiration expiration;
  private final Clock clock;

  private CdcEngine<String, JsonNode> cdcEngine;

  @Override
  public void init(ProcessorContext<String, JsonNode> context) {
    Processor.super.init(context);

    this.cdcEngine =
        new CdcEngine<>(
            new KafkaKeyValueStore(context.getStateStore(storeName)),
            new KafkaCdcEventHandler(context, clock, expiration.getRetention()));

    context.schedule(
        expiration.getPunctuationInterval(),
        PunctuationType.WALL_CLOCK_TIME,
        t -> {
          cdcEngine.deleteExpired((k, v) -> reporter.increment(ChangeEventType.EXPIRE));
          reporter.reportAndReset();
        });
  }

  @Override
  public void process(Record<String, JsonNode> record) {
    cdcEngine.handleEvent(record.key(), record.value()).ifPresent(reporter::increment);
  }

  @Override
  public void close() {
    Processor.super.close();
  }
}
