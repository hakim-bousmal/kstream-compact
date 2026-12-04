package com.hbo.compact.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.hbo.compact.property.FilterProperties;
import java.util.Objects;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class FilterValuesAnyMatch {

  private final FilterProperties filterProperties;

  public boolean isValid(String ignored, JsonNode node) {
    if (node == null) return true;
    return filterProperties.getAnyMatch().entrySet().stream()
        .noneMatch(kv -> Objects.equals(node.at(kv.getKey()).asText(), kv.getValue()));
  }
}
