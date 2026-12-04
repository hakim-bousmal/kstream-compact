package com.hbo.compact.service.databus;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.hbo.compact.json.Json;
import java.time.Instant;
import java.time.format.DateTimeParseException;

/**
 * Métadonnées databus, écrites directement dans le message (pas de copie : le message n'est plus
 * partagé à ce stade de la topologie).
 */
public final class DatabusMetadata {
  private DatabusMetadata() {}

  /** Ajoute l'étape de lignage suivante (stageN) sous /databus/event/lineage. */
  public static JsonNode addLineageStage(
      JsonNode input, String applicationId, Instant now, String localHostName) {
    ObjectNode lineage = ((ObjectNode) input).withObject("/databus/event/lineage");
    int previousStage = lineage.path("last_stage").asInt();
    int stage = previousStage + 1;
    String previousTimestamp = lineage.path("stage" + previousStage).path("timestamp").asText();

    lineage.put("last_stage", stage);
    ObjectNode stageNode =
        lineage
            .withObject("/stage" + stage)
            .put("timestamp", now.toString())
            .put("host", localHostName)
            .put("pipeline_id", applicationId.isBlank() ? "Kafka Stream" : applicationId)
            .put("processing_duration_ms", millisSince(previousTimestamp, now));
    // taille du message avant l'ajout de event_size, comme la version d'origine
    stageNode.put("event_size", Json.serializedSize(input));
    return input;
  }

  /** Remplace /databus/flow/name par flowName, seulement si ce champ texte existe déjà. */
  public static JsonNode setFlowName(JsonNode node, String flowName) {
    if (node != null && node.at("/databus/flow/name").isTextual()) {
      ((ObjectNode) node.at("/databus/flow")).put("name", flowName);
    }
    return node;
  }

  private static long millisSince(String start, Instant end) {
    if (start.isBlank()) return 0L;
    try {
      return end.toEpochMilli() - Instant.parse(start).toEpochMilli();
    } catch (DateTimeParseException | ArithmeticException e) {
      return 0L;
    }
  }
}