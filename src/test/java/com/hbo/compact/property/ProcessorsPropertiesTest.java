package com.hbo.compact.property;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.context.ConfigurationPropertiesAutoConfiguration;
import org.springframework.boot.autoconfigure.validation.ValidationAutoConfiguration;
import org.springframework.boot.convert.ApplicationConversionService;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.core.convert.ConversionService;

class ProcessorsPropertiesTest {

  private final ApplicationContextRunner contextBuilder =
      new ApplicationContextRunner()
          .withConfiguration(
              AutoConfigurations.of(
                  ConfigurationPropertiesAutoConfiguration.class,
                  ValidationAutoConfiguration.class))
          .withUserConfiguration(ProcessorsProperties.class);

  private final ConversionService conversionService =
      ApplicationConversionService.getSharedInstance();

  @Test
  void should_fail_fast_when_required_punctuation_interval_is_missing() {
    contextBuilder
        .withPropertyValues(
            "processors.deduplication.emit-interval=20m", "processors.expiration.retention=15d")
        .run(
            context -> {
              assertThat(context).hasFailed();
              assertThat(context.getStartupFailure())
                  .hasStackTraceContaining("punctuationInterval");
            });
  }

  @Test
  void should_fail_fast_when_required_expiration_retention_is_missing() {
    contextBuilder
        .withPropertyValues(
            "processors.deduplication.emit-interval=20m",
            "processors.deduplication.punctuationInterval=5m",
            "processors.expiration.punctuationInterval=1h")
        .run(
            context -> {
              assertThat(context).hasFailed();
              assertThat(context.getStartupFailure()).hasStackTraceContaining("retention");
            });
  }

  @ParameterizedTest
  @CsvSource({"0s", "-1s"})
  void should_fail_fast_when_expiration_retention_is_not_positive(String retention) {
    contextBuilder
        .withPropertyValues(
            "processors.deduplication.emit-interval=20m",
            "processors.deduplication.punctuationInterval=5m",
            "processors.expiration.punctuationInterval=1h",
            "processors.expiration.retention=" + retention)
        .run(
            context -> {
              assertThat(context).hasFailed();
              assertThat(context.getStartupFailure())
                  .hasStackTraceContaining("retention must be strictly positive");
            });
  }

  @ParameterizedTest
  @CsvSource({"20s, 5s, 15m, 1m", "20m, 5m, 15d, 1d", "20d, 5d, 15ms, 1ms"})
  void should_bind_valid_expiration_and_deduplication_properties(
      String emitInterval,
      String deduplicationPunctuationInterval,
      String retention,
      String expirationPunctuationInterval) {
    contextBuilder
        .withPropertyValues(
            "processors.deduplication.emit-interval=" + emitInterval,
            "processors.deduplication.punctuationInterval=" + deduplicationPunctuationInterval,
            "processors.expiration.retention=" + retention,
            "processors.expiration.punctuationInterval=" + expirationPunctuationInterval)
        .run(
            context -> {
              assertThat(context).hasNotFailed();
              var bean = context.getBean(ProcessorsProperties.class);
              assertThat(bean.getDeduplication().getEmitInterval())
                  .isEqualTo(conversionService.convert(emitInterval, Duration.class));
              assertThat(bean.getDeduplication().getPunctuationInterval())
                  .isEqualTo(
                      conversionService.convert(deduplicationPunctuationInterval, Duration.class));
              assertThat(bean.getExpiration().getRetention())
                  .isEqualTo(conversionService.convert(retention, Duration.class));
              assertThat(bean.getExpiration().getPunctuationInterval())
                  .isEqualTo(
                      conversionService.convert(expirationPunctuationInterval, Duration.class));
            });
  }
}
