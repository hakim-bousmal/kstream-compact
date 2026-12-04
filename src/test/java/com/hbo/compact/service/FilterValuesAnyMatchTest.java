package com.hbo.compact.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.hbo.compact.property.FilterProperties;
import java.util.Collections;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class FilterValuesAnyMatchTest {

  @Mock private FilterProperties filterProperties;

  @InjectMocks private FilterValuesAnyMatch filterValuesAnyMatch;

  @Test
  void isValid_WHEN_matches_THEN_return_false() {
    when(filterProperties.getAnyMatch()).thenReturn(Map.of("/user/name", "SAM"));
    var node = JsonNodeFactory.instance.objectNode();
    node.withObject("/user").put("name", "SAM");

    assertThat(filterValuesAnyMatch.isValid(null, node)).isFalse();
  }

  @Test
  void isValid_WHEN_no_matches_THEN_return_true() {
    when(filterProperties.getAnyMatch()).thenReturn(Map.of("/user/name", "SAM"));
    var node = JsonNodeFactory.instance.objectNode();
    node.withObject("/user").put("name", "Sam");

    assertThat(filterValuesAnyMatch.isValid(null, node)).isTrue();
  }

  @Test
  void isValid_WHEN_emptyMap_THEN_return_true() {
    when(filterProperties.getAnyMatch()).thenReturn(Collections.emptyMap());
    var node = JsonNodeFactory.instance.objectNode();
    node.withObject("/user").put("name", "SAM");

    assertThat(filterValuesAnyMatch.isValid(null, node)).isTrue();
  }
}
