package com.hbo.compact.cdc;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

class ChangeDetectorTest {

  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

  @Test
  void computeHash_should_ignore_json_object_field_order() throws Exception {
    JsonNode left = OBJECT_MAPPER.readTree("{\"id\":1,\"name\":\"Alice\",\"active\":true}");
    JsonNode right = OBJECT_MAPPER.readTree("{\"active\":true,\"id\":1,\"name\":\"Alice\"}");

    assertThat(ChangeDetector.computeHash(left)).isEqualTo(ChangeDetector.computeHash(right));
  }

  @Test
  void detectChanges_should_detect_real_value_changes() throws Exception {
    JsonNode left = OBJECT_MAPPER.readTree("{\"id\":1,\"name\":\"Alice\"}");
    JsonNode right = OBJECT_MAPPER.readTree("{\"id\":1,\"name\":\"Bob\"}");

    assertThat(ChangeDetector.detectChanges(left, right)).isTrue();
  }

  @Test
  void detectChanges_WHEN_no_change_THEN_return_false() {
    ObjectNode left = OBJECT_MAPPER.createObjectNode();
    ObjectNode right = OBJECT_MAPPER.createObjectNode();

    Stream.of(left, right)
        .forEach(
            n -> {
              n.withObject("/user").put("name", "USER_NAME");
              n.withObject("/user/address").put("city", "USER_CITY");
              n.withObject("/user/address").put("country", "USER_COUNTY");
              n.withObject("/cdc").put("hash", "HASH");
            });

    assertThat(ChangeDetector.detectChanges(left, right)).isFalse();
  }

  @Test
  void detectChanges_WHEN_change_THEN_return_true() {
    ObjectNode left = OBJECT_MAPPER.createObjectNode();
    ObjectNode right = OBJECT_MAPPER.createObjectNode();

    Stream.of(left, right)
        .forEach(
            n -> {
              n.withObject("/user").put("name", "USER_NAME");
              n.withObject("/user/address").put("city", "USER_CITY");
              n.withObject("/user/address").put("country", "USER_COUNTY");
            });
    right.withObject("/cdc").put("hash", "NEW_HASH");

    assertThat(ChangeDetector.detectChanges(left, right)).isTrue();
  }
}
