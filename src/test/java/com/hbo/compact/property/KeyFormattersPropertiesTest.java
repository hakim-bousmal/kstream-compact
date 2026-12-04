package com.hbo.compact.property;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.junit.jupiter.SpringExtension;

@ExtendWith(SpringExtension.class)
@EnableConfigurationProperties
@TestPropertySource(
    properties = {
      "key-formatters[0].function=formatter1",
      "key-formatters[1].function=formatter2",
      "key-formatters[1].params.value=params2"
    })
@ContextConfiguration(classes = KeyFormattersProperties.class)
class KeyFormattersPropertiesTest {

  @Autowired private KeyFormattersProperties properties;

  @Test
  void properties_should_retrieve_values() {
    assertEquals(2, properties.getKeyFormatters().size());
  }
}
