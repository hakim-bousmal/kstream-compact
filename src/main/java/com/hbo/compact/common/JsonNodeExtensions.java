package com.hbo.compact.common;

import static java.util.function.Predicate.not;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.Map;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.regex.Pattern;
import lombok.experimental.UtilityClass;

@UtilityClass
public class JsonNodeExtensions {
  private static final Pattern TRAILING_SLASH_PATTERN = Pattern.compile("/$");

  /** Mutable Setter */
  public static Consumer<JsonNode> setValueAtPath(String value, String path) {
    return node ->
        Optional.of(path)
            .filter(not(String::isBlank))
            .map(p -> p.replaceAll(TRAILING_SLASH_PATTERN.pattern(), ""))
            .map(JsonPointer::compile)
            .map(
                jsonPointer ->
                    Map.entry(jsonPointer.head(), jsonPointer.last().getMatchingProperty()))
            .ifPresent(
                entry -> {
                  var pathWithoutFieldName = entry.getKey();
                  var fieldName = entry.getValue();
                  node.withObject(pathWithoutFieldName).put(fieldName, value);
                });
  }

  /** Mutable Setter */
  public static Consumer<JsonNode> setNodeAtPath(JsonNode other, String path) {
    return node ->
        Optional.of(path)
            .filter(not(String::isBlank))
            .map(p -> p.replaceAll(TRAILING_SLASH_PATTERN.pattern(), ""))
            .map(JsonPointer::compile)
            .map(
                jsonPointer ->
                    Map.entry(jsonPointer.head(), jsonPointer.last().getMatchingProperty()))
            .ifPresent(
                entry -> {
                  var pathWithoutFieldName = entry.getKey();
                  var fieldName = entry.getValue();
                  node.withObject(pathWithoutFieldName).set(fieldName, other);
                });
  }

  /** Mutable Setter */
  public static Consumer<String> removeAtPath(JsonNode node) {
    return path ->
        Optional.of(path)
            .filter(not(String::isBlank))
            .map(p -> p.replaceAll(TRAILING_SLASH_PATTERN.pattern(), ""))
            .map(JsonPointer::compile)
            .map(
                jsonPointer ->
                    Map.entry(jsonPointer.head(), jsonPointer.last().getMatchingProperty()))
            .ifPresent(
                entry -> {
                  var pathWithoutFieldName = entry.getKey();
                  var fieldName = entry.getValue();
                  node.withObject(pathWithoutFieldName).remove(fieldName);
                  recRemoveMissingNodes(path, node);
                });
  }

  public static void recRemoveMissingNodes(String path, JsonNode node) {
    var head = path.substring(0, path.lastIndexOf('/'));
    var propertyName = path.substring(path.lastIndexOf('/') + 1);

    if (node.at(path).isEmpty()) {
      if (head.isBlank()) {
        ((ObjectNode) node).remove(propertyName);
      } else {
        node.withObject(head).remove(propertyName);
        recRemoveMissingNodes(head, node);
      }
    }
  }
}
