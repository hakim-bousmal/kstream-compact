package com.hbo.compact.property;

import com.hbo.compact.keyformatter.FunctionInvocation;
import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

@Getter
@Setter
@Configuration
@ConfigurationProperties
public class KeyFormattersProperties {
  private List<FunctionInvocation> keyFormatters;
}
