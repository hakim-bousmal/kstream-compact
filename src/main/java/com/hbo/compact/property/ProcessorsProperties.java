package com.hbo.compact.property;

import jakarta.validation.Valid;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.NotNull;
import java.time.Duration;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.Setter;
import lombok.ToString;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;
import org.springframework.validation.annotation.Validated;

@Getter
@Setter
@Configuration
@ConfigurationProperties(prefix = "processors")
@Validated
public class ProcessorsProperties {
  @Valid @NotNull private Deduplication deduplication;
  @Valid @NotNull private Expiration expiration;

  @Getter
  @Setter
  @ToString
  @EqualsAndHashCode
  public static class Deduplication {
    @NotNull private Duration emitInterval;
    @NotNull private Duration punctuationInterval;

    @AssertTrue(message = "emitInterval must be strictly positive")
    public boolean isEmitIntervalStrictlyPositive() {
      return !emitInterval.isNegative() && !emitInterval.isZero();
    }

    @AssertTrue(message = "punctuationInterval must be strictly positive")
    public boolean isPunctuationIntervalStrictlyPositive() {
      return !punctuationInterval.isNegative() && !punctuationInterval.isZero();
    }
  }

  @Getter
  @Setter
  @ToString
  @EqualsAndHashCode
  public static class Expiration {
    @NotNull private Duration retention;
    @NotNull private Duration punctuationInterval;

    @AssertTrue(message = "retention must be strictly positive")
    public boolean isRetentionStrictlyPositive() {
      return !retention.isNegative() && !retention.isZero();
    }

    @AssertTrue(message = "punctuationInterval must be strictly positive")
    public boolean isPunctuationIntervalStrictlyPositive() {
      return !punctuationInterval.isNegative() && !punctuationInterval.isZero();
    }
  }
}
