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
@TestPropertySource(
    properties = {
      "topics.input-topic=input-topic-value",
      "topics.output-topic=output-topic-value",
      "topics.cdc-store=cdc-store",
      "topics.deduplication-store=deduplication-store"
    })
@ContextConfiguration(classes = TopicsProperties.class)
class TopicsPropertiesTest {

  @Autowired private TopicsProperties properties;

  @Test
  void properties_should_retrieve_values() {
    assertThat(properties.getInputTopic()).isEqualTo("input-topic-value");
    assertThat(properties.getOutputTopic()).isEqualTo("output-topic-value");
    assertThat(properties.getCdcStore()).isEqualTo("cdc-store");
    assertThat(properties.getDeduplicationStore()).isEqualTo("deduplication-store");
  }
}
