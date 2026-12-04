package com.hbo.compact.common;

import static com.hbo.compact.common.JsonNodeHashing.applyHashIncludeExclude;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class JsonNodeHashingTest {

  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

  private ObjectNode node;

  @BeforeEach
  void setUp() {
    node = OBJECT_MAPPER.createObjectNode();
    node.withObject("/user").put("name", "USER_NAME").put("id", "USER_ID");
    node.withObject("/user/address").put("city", "USER_CITY").put("country", "USER_COUNTY");
    node.withObject("/server").put("id", "SERVER_ID");
    node.put("@timestamp", "2025-06-02T12:00:00+02:00");
    node.withObject("/metadata").put("field1", "FIELD_VALUE_1").put("field2", "FIELD_VALUE_2");
  }

  @Test
  void applyHashIncludeExclude_WHEN_include_THEN_keep_only_included() {
    JsonNode result =
        applyHashIncludeExclude(node, List.of("/user", "/server"), Collections.emptyList());

    assertThat(result.at("/user")).isNotEmpty();
    assertThat(result.at("/server")).isNotEmpty();
    assertThat(result.at("/@timestamp")).isEmpty();
    assertThat(result.at("/metadata")).isEmpty();
  }

  @Test
  void applyHashIncludeExclude_WHEN_exclude_THEN_keep_remaining_fields() {
    JsonNode result =
        applyHashIncludeExclude(node, Collections.emptyList(), List.of("/@timestamp"));

    assertThat(result.at("/user")).isNotEmpty();
    assertThat(result.at("/server")).isNotEmpty();
    assertThat(result.at("/@timestamp")).isEmpty();
    assertThat(result.at("/metadata")).isNotEmpty();
  }

  @Test
  void applyHashIncludeExclude_WHEN_include_AND_exclude_THEN_apply_both() {
    JsonNode result =
        applyHashIncludeExclude(
            node,
            List.of("/user", "/server", "/metadata"),
            List.of("/user/address", "/metadata/field1"));

    assertThat(result.at("/user")).isNotEmpty();
    assertThat(result.at("/user/address")).isEmpty();
    assertThat(result.at("/server")).isNotEmpty();
    assertThat(result.at("/@timestamp")).isEmpty();
    assertThat(result.at("/metadata/field1").isMissingNode()).isTrue();
    assertThat(result.at("/metadata/field2").isMissingNode()).isFalse();
  }
}
