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
      "logs.paths.hash=/cdc/hash",
      "logs.paths.timestamp=/cdc/timestamp",
      "logs.paths.status=/cdc/status",
      "logs.hash.include[0]=/hr",
      "logs.hash.include[1]=/inventory",
      "logs.hash.exclude[0]=/@timestamp"
    })
@ContextConfiguration(classes = LogsProperties.class)
class LogsPropertiesTest {

  @Autowired private LogsProperties properties;

  @Test
  void properties_should_retrieve_hash() {
    LogsProperties.Hash hash = properties.getHash();
    assertThat(hash.getInclude()).containsExactly("/hr", "/inventory");
    assertThat(hash.getExclude()).containsExactly("/@timestamp");
  }

  @Test
  void properties_should_retrieve_paths() {
    LogsProperties.Paths paths = properties.getPaths();
    assertThat(paths.getHash()).isEqualTo("/cdc/hash");
    assertThat(paths.getTimestamp()).isEqualTo("/cdc/timestamp");
    assertThat(paths.getStatus()).isEqualTo("/cdc/status");
  }
}
