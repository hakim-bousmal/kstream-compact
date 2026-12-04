package com.hbo.compact;

import com.hbo.compact.cdc.CdcMetricsReporter;
import com.hbo.compact.keyformatter.KeyFormatterComposer;
import com.hbo.compact.keyformatter.KeyFormatterMapper;
import com.hbo.compact.keyformatter.functions.ToLowerCase;
import com.hbo.compact.service.databus.SetDatabusEventLineage;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.util.List;
import org.apache.kafka.streams.StreamsBuilder;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.context.annotation.Configuration;

@TestConfiguration
public class TestConfig {
  @Bean
  public StreamsBuilder streamsBuilder() {
    return new StreamsBuilder();
  }

  @Bean
  public Clock clock() {
    return Clock.fixed(Instant.parse("2024-05-10T10:00:00.000Z"), ZoneId.systemDefault());
  }

  @Bean
  public String localHostName() {
    return "single-app-local-host-name";
  }

  @Bean
  public SetDatabusEventLineage setDatabusMetadata() {
    return new SetDatabusEventLineage(clock(), localHostName());
  }

  @Bean
  public ToLowerCase toLowerCase() {
    return new ToLowerCase();
  }

  @Bean
  public KeyFormatterMapper keyFormatterMapper(ToLowerCase toLowerCase) {
    return new KeyFormatterMapper(List.of(toLowerCase));
  }

  @Bean
  public KeyFormatterComposer keyFormatterComposer(KeyFormatterMapper mapper) {
    return new KeyFormatterComposer(mapper);
  }

  @Bean
  public CdcMetricsReporter cdcMetricsReporter() {
    return new CdcMetricsReporter();
  }

  @Configuration
  @ComponentScan("com.hbo.compact.configuration")
  public static class Configurations {}

  @Configuration
  @ComponentScan("com.hbo.compact.property")
  public static class AppProperties {}
}
