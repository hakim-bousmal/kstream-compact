package com.hbo.compact.common;

import static com.hbo.compact.cdc.CdcMessageBridge.updateHash;
import static com.hbo.compact.common.JsonNodeExtensions.removeAtPath;
import static com.hbo.compact.common.JsonNodeExtensions.setNodeAtPath;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.hbo.compact.cdc.ChangeDetector;
import java.util.List;
import java.util.Objects;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;
import lombok.experimental.UtilityClass;

@UtilityClass
public class JsonNodeHashing {
  public static UnaryOperator<JsonNode> withHash(List<String> include, List<String> exclude) {
    return node ->
        Stream.ofNullable(node)
            .filter(Objects::nonNull)
            .map(n -> applyHashIncludeExclude(n, include, exclude))
            .map(ChangeDetector::computeHash)
            .map(hash -> updateHash(hash).apply(node))
            .findFirst()
            .orElse(node);
  }

  static JsonNode applyHashIncludeExclude(
      JsonNode node, List<String> include, List<String> exclude) {
    JsonNode newNode;

    if (include.isEmpty()) newNode = node.deepCopy();
    else newNode = JsonNodeFactory.instance.objectNode();

    include.forEach(path -> setNodeAtPath(node.at(path), path).accept(newNode));
    exclude.forEach(path -> removeAtPath(newNode).accept(path));
    return newNode;
  }
}
