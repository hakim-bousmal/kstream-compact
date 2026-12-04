package com.hbo.compact.property;

import static com.hbo.compact.property.RegexPattern.PATH_PATTERN;

import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Pattern;
import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;
import org.springframework.validation.annotation.Validated;

@Getter
@Setter
@Configuration
@ConfigurationProperties(prefix = "keep")
@Validated
public class KeepProperties {

  @NotEmpty private List<@Pattern(regexp = PATH_PATTERN) String> fields;
}
