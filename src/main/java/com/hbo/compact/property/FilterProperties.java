package com.hbo.compact.property;

import static com.hbo.compact.property.RegexPattern.PATH_PATTERN;

import jakarta.validation.constraints.Pattern;
import java.util.Collections;
import java.util.Map;
import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;
import org.springframework.validation.annotation.Validated;

@Getter
@Setter
@Configuration
@ConfigurationProperties(prefix = "filter")
@Validated
public class FilterProperties {
  private Map<@Pattern(regexp = PATH_PATTERN) String, String> anyMatch = Collections.emptyMap();
}
