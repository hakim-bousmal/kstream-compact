package com.hbo.compact.cdc;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.hbo.compact.json.JsonPath;
import com.hbo.compact.property.LogsProperties;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class MessageHasherTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();
  private static final CdcPaths PATHS =
      new CdcPaths(JsonPath.of("/cdc/hash"), JsonPath.of("/cdc/status"), JsonPath.of("/@timestamp"));

  private ObjectNode node;

  @BeforeEach
  void setUp() {
    node = MAPPER.createObjectNode();
    node.withObject("/user").put("name", "USER_NAME").put("id", "USER_ID");
    node.withObject("/user/address").put("city", "USER_CITY").put("country", "USER_COUNTY");
    node.withObject("/server").put("id", "SERVER_ID");
    node.put("@timestamp", "2025-06-02T12:00:00+02:00");
    node.withObject("/metadata").put("field1", "FIELD_VALUE_1").put("field2", "FIELD_VALUE_2");
  }

  private static MessageHasher hasher(List<String> include, List<String> exclude) {
    var hash = new LogsProperties.Hash();
    hash.setInclude(include);
    hash.setExclude(exclude);
    return new MessageHasher(hash, PATHS);
  }

  @Test
  void include_keeps_only_included() {
    JsonNode part = hasher(List.of("/user", "/server"), List.of()).hashedPart(node);
    assertThat(part.at("/user")).isNotEmpty();
    assertThat(part.at("/server")).isNotEmpty();
    assertThat(part.at("/@timestamp").isMissingNode()).isTrue();
    assertThat(part.at("/metadata").isMissingNode()).isTrue();
  }

  @Test
  void exclude_keeps_remaining_fields_without_touching_the_message() {
    JsonNode part = hasher(List.of(), List.of("/@timestamp")).hashedPart(node);
    assertThat(part.at("/@timestamp").isMissingNode()).isTrue();
    assertThat(part.at("/metadata")).isNotEmpty();
    assertThat(node.at("/@timestamp").isMissingNode()).isFalse(); // bug de l'ancienne version corrigé
  }

  @Test
  void include_and_exclude_apply_both_without_touching_the_message() {
    JsonNode part =
        hasher(List.of("/user", "/server", "/metadata"), List.of("/user/address", "/metadata/field1"))
            .hashedPart(node);
    assertThat(part.at("/user/address").isMissingNode()).isTrue();
    assertThat(part.at("/metadata/field1").isMissingNode()).isTrue();
    assertThat(part.at("/metadata/field2").isMissingNode()).isFalse();
    assertThat(node.at("/user/address").isMissingNode()).isFalse();
    assertThat(node.at("/metadata/field1").isMissingNode()).isFalse();
  }

  @Test
  void addHash_writes_hash_in_place() {
    hasher(List.of("/user"), List.of()).addHash(node);
    assertThat(node.at("/cdc/hash").asText()).hasSize(64);
  }

  @Test
  void hash_ignores_fields_outside_include() {
    var hasher = hasher(List.of("/user"), List.of());
    String before = CanonicalHash.of(hasher.hashedPart(node));
    node.put("@timestamp", "2030-01-01T00:00:00Z");
    assertThat(CanonicalHash.of(hasher.hashedPart(node))).isEqualTo(before);
  }

  @Test
  void tombstone_passes_through() {
    assertThat(hasher(List.of(), List.of()).addHash(null)).isNull();
  }
}