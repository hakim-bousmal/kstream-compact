package com.hbo.compact.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.hbo.compact.json.JsonPath;
import com.hbo.compact.property.FilterProperties;
import java.util.Map;
import org.springframework.stereotype.Component;

/**
 * Filtre d'exclusion (filter.any-match) : un message est rejeté dès qu'un des champs configurés a
 * la valeur indiquée. Les tombstones passent toujours.
 */
@Component
public class FilterValuesAnyMatch {
  private final Map<JsonPath, String> excludedValues;

  public FilterValuesAnyMatch(FilterProperties filterProperties) {
    this.excludedValues =
        filterProperties.getAnyMatch().entrySet().stream()
            .collect(
                java.util.stream.Collectors.toUnmodifiableMap(
                    e -> JsonPath.of(e.getKey()), Map.Entry::getValue));
  }

  public boolean isValid(String ignored, JsonNode node) {
    if (node == null) return true;
    for (var excluded : excludedValues.entrySet()) {
      if (excluded.getValue().equals(excluded.getKey().read(node).asText())) {
        return false;
      }
    }
    return true;
  }
}
