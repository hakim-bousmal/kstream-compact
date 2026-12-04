package com.hbo.compact.configuration;

import com.hbo.compact.cdc.CdcPaths;
import com.hbo.compact.property.LogsProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

@Configuration
@Import(LogsProperties.class)
public class LogsPropertiesConfiguration {
  @Bean
  public LogsProperties.Paths pathsProperties(LogsProperties logsProperties) {
    return logsProperties.getPaths();
  }

  @Bean
  public LogsProperties.Hash hashProperties(LogsProperties logsProperties) {
    return logsProperties.getHash();
  }

  @Bean
  public CdcPaths cdcPaths(LogsProperties.Paths paths) {
    return CdcPaths.from(paths);
  }
}