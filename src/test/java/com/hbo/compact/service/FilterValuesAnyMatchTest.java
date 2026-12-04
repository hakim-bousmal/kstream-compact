package com.hbo.compact.service;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.hbo.compact.property.FilterProperties;
import java.util.Map;
import org.junit.jupiter.api.Test;

class FilterValuesAnyMatchTest {

  private static FilterValuesAnyMatch filter(Map<String, String> anyMatch) {
    var properties = new FilterProperties();
    properties.setAnyMatch(anyMatch);
    return new FilterValuesAnyMatch(properties);
  }

  private static ObjectNode userNamed(String name) {
    var node = JsonNodeFactory.instance.objectNode();
    node.withObject("/user").put("name", name);
    return node;
  }

  @Test
  void isValid_WHEN_matches_THEN_return_false() {
    assertThat(filter(Map.of("/user/name", "SAM")).isValid(null, userNamed("SAM"))).isFalse();
  }

  @Test
  void isValid_WHEN_no_matches_THEN_return_true() {
    assertThat(filter(Map.of("/user/name", "SAM")).isValid(null, userNamed("Sam"))).isTrue();
  }

  @Test
  void isValid_WHEN_emptyMap_THEN_return_true() {
    assertThat(filter(Map.of()).isValid(null, userNamed("SAM"))).isTrue();
  }

  @Test
  void isValid_WHEN_tombstone_THEN_return_true() {
    assertThat(filter(Map.of("/user/name", "SAM")).isValid(null, null)).isTrue();
  }
}