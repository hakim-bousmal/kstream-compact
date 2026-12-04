package com.hbo.compact.cdc;

import static com.hbo.compact.common.JsonNodeExtensions.setValueAtPath;
import static java.util.function.Predicate.not;

import com.fasterxml.jackson.databind.JsonNode;
import com.hbo.compact.property.LogsProperties;
import jakarta.annotation.PostConstruct;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.temporal.TemporalAccessor;
import java.util.Optional;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class CdcMessageBridge {
  private final LogsProperties.Paths paths;

  public static String TIMESTAMP_PATH;
  public static String STATUS_PATH;
  public static String HASH_PATH;

  @PostConstruct
  void setStaticVariables() {
    TIMESTAMP_PATH = paths.getTimestamp();
    STATUS_PATH = paths.getStatus();
    HASH_PATH = paths.getHash();
  }

  /**
   * Add if missing or Update hash into JsonNode
   *
   * @param hash gives message hash
   * @return node with message hash
   */
  public static UnaryOperator<JsonNode> updateHash(String hash) {
    return node ->
        Stream.of(node)
            .map(JsonNode::deepCopy)
            .map(JsonNode.class::cast)
            .peek(setValueAtPath(hash, HASH_PATH))
            .findFirst()
            .orElse(null);
  }

  public static String getHashFromNode(JsonNode node) {
    return node.at(HASH_PATH).textValue();
  }

  /**
   * Add if missing or Update change status into JsonNode
   *
   * @param changeEventType gives change status
   * @return node with change status set
   */
  public static UnaryOperator<JsonNode> updateStatus(ChangeEventType changeEventType) {
    return node ->
        Optional.ofNullable(node)
            .map(JsonNode::deepCopy)
            .map(JsonNode.class::cast)
            .map(
                n -> {
                  setValueAtPath(changeEventType.name(), STATUS_PATH).accept(n);
                  return n;
                })
            .orElse(node);
  }

  public static Optional<TemporalAccessor> extractTimestamp(JsonNode node) {
    return Optional.ofNullable(node)
        .map(n -> n.at(TIMESTAMP_PATH))
        .map(JsonNode::textValue)
        .filter(not(String::isBlank))
        .flatMap(CdcMessageBridge::parseTimestamp);
  }

  private static Optional<TemporalAccessor> parseTimestamp(String timestamp) {
    try {
      return Optional.of(DateTimeFormatter.ISO_OFFSET_DATE_TIME.parse(timestamp));
    } catch (DateTimeParseException e) {
      log.warn("Skipping retention check for invalid {} value: {}", TIMESTAMP_PATH, timestamp);
      return Optional.empty();
    }
  }
}
