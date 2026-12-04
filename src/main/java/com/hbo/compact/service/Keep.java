package com.hbo.compact.service;

import static com.hbo.compact.common.JsonNodeExtensions.setNodeAtPath;
import static java.util.function.Predicate.not;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.hbo.compact.property.KeepProperties;
import java.util.Map;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class Keep {
  private final KeepProperties keepProperties;

  public JsonNode filterFields(JsonNode node) {
    if (node == null) return null;
    var newNode = JsonNodeFactory.instance.objectNode();
    keepProperties.getFields().stream()
        .map(element -> Map.entry(element, node.at(element)))
        .filter(not(p -> p.getValue().isMissingNode()))
        .forEach(entry -> setNodeAtPath(entry.getValue(), entry.getKey()).accept(newNode));
    return newNode;
  }
}
