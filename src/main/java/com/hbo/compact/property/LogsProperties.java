package com.hbo.compact.property;

import static com.hbo.compact.property.RegexPattern.PATH_PATTERN;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import java.util.Collections;
import java.util.List;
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
@ConfigurationProperties(prefix = "logs")
@Validated
public class LogsProperties {
  @Valid @NotNull private Paths paths;
  @Valid @NotNull private Hash hash;

  @Getter
  @Setter
  @ToString
  @EqualsAndHashCode
  public static class Paths {
    @NotBlank private String hash;
    @NotBlank private String status;
    @NotBlank private String timestamp;
  }

  @Getter
  @Setter
  @ToString
  @EqualsAndHashCode
  public static class Hash {
    private List<@Pattern(regexp = PATH_PATTERN) String> include = Collections.emptyList();
    private List<@Pattern(regexp = PATH_PATTERN) String> exclude = Collections.emptyList();
  }
}
