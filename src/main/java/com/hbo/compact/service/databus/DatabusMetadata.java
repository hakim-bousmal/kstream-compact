package com.hbo.compact.service.databus;

import static java.util.function.Predicate.not;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.time.Clock;
import java.time.Instant;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import lombok.NonNull;
import lombok.experimental.UtilityClass;

@UtilityClass
public class DatabusMetadata {

  public static JsonNode set(
      final @NonNull JsonNode input,
      final @NonNull String applicationId,
      final @NonNull Clock clock,
      final @NonNull String localHostName) {
    var buffer = (ObjectNode) input.deepCopy();
    int previousStageIndex = buffer.at("/databus/event/lineage/last_stage").asInt();
    int stageIndex = previousStageIndex + 1;
    String stageValue = "stage" + stageIndex;

    Instant instant = clock.instant();

    String previousTimestamp =
        buffer.at("/databus/event/lineage/stage" + previousStageIndex + "/timestamp").asText();

    long processDurationInMs = getTimeInMsBetween(previousTimestamp, instant);

    String pipelineId = applicationId.isBlank() ? "Kafka Stream" : applicationId;

    buffer
        .withObject("/databus/event/lineage")
        .put("last_stage", stageIndex)
        .withObject("/" + stageValue)
        .put("timestamp", instant.toString())
        .put("host", localHostName)
        .put("pipeline_id", pipelineId)
        .put("processing_duration_ms", processDurationInMs)
        .put("event_size", countChars(buffer.toString()));

    return buffer;
  }

  public static UnaryOperator<JsonNode> setFlowName(String flowName) {
    return node -> {
      if (node == null) return null;
      JsonNode copy = node.deepCopy();
      Optional.of(copy)
          .map(c -> c.at("/databus/flow/name"))
          .map(JsonNode::textValue)
          .map(ignored -> flowName)
          .map(fn -> copy.withObject("/databus/flow").put("name", fn));
      return copy;
    };
  }

  private static Long getTimeInMsBetween(String start, Instant end) {
    return Optional.of(start)
        .filter(not(String::isBlank))
        .map(mapOnError(Instant::parse, null))
        .map(mapOnError(Instant::toEpochMilli, null))
        .map(previous -> end.toEpochMilli() - previous)
        .orElse(0L);
  }

  private static int countChars(String value) {
    return value.getBytes().length;
  }

  private static <T, R> Function<T, R> mapOnError(Function<T, R> function, R defaultValue) {
    return t -> {
      try {
        return function.apply(t);
      } catch (RuntimeException e) {
        return defaultValue;
      }
    };
  }
}
