package com.hbo.compact.property;

import jakarta.validation.constraints.NotBlank;
import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;
import org.springframework.validation.annotation.Validated;

@Getter
@Setter
@Configuration
@ConfigurationProperties(prefix = "topics")
@Validated
public class TopicsProperties {
  @NotBlank private String inputTopic;
  @NotBlank private String outputTopic;
  @NotBlank private String cdcStore;
  @NotBlank private String deduplicationStore;
}
