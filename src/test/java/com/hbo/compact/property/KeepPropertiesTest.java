package com.hbo.compact.property;

import static com.hbo.compact.property.RegexPattern.PATH_PATTERN;
import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.junit.jupiter.SpringExtension;

@ExtendWith(SpringExtension.class)
@EnableConfigurationProperties
@TestPropertySource(
    properties = {
      "keep.fields[0]=/databus/flow/owner/entity",
      "keep.fields[1]=/hr",
      "keep.fields[2]=/inventory"
    })
@ContextConfiguration(classes = KeepProperties.class)
class KeepPropertiesTest {

  @Autowired private KeepProperties properties;

  @ParameterizedTest
  @CsvSource({
    "/@timestamp, true",
    "/databus, true",
    "/databus/flow/owner/entity, true",
    "/hr, true",
    "/inventory, true",
    "inventory/asset/ip, false",
    "inventory, false"
  })
  void path_pattern_validation(String path, boolean expected) {
    assertThat(path.matches(PATH_PATTERN)).isEqualTo(expected);
  }

  @Test
  void properties_should_retrieve_values() {
    assertThat(properties.getFields())
        .containsExactly("/databus/flow/owner/entity", "/hr", "/inventory");
  }
}
