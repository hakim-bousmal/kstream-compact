package com.hbo.compact.property;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.junit.jupiter.SpringExtension;

@ExtendWith(SpringExtension.class)
@EnableConfigurationProperties
@TestPropertySource(properties = {"databus-metadata.flow-name=topic-compact"})
@ContextConfiguration(classes = DatabusMetadataProperties.class)
class DatabusMetadataPropertiesTest {

  @Autowired private DatabusMetadataProperties properties;

  @Test
  void properties_should_retrieve_values() {
    assertThat(properties.getFlowName()).isEqualTo("topic-compact");
  }
}
