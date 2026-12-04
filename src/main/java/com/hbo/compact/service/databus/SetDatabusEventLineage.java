package com.hbo.compact.service.databus;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Clock;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class SetDatabusEventLineage {
  private final Clock clock;
  private final String localHostName;

  @Value("${spring.application.name}")
  private String appName;

  public SetDatabusEventLineage(Clock clock, String localHostName) {
    this.clock = clock;
    this.localHostName = localHostName;
  }

  public JsonNode apply(JsonNode node) {
    return node == null ? null : DatabusMetadata.addLineageStage(node, appName, clock.instant(), localHostName);
  }
}