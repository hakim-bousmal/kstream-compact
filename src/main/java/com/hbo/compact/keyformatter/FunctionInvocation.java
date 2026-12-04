package com.hbo.compact.keyformatter;

import jakarta.validation.constraints.NotBlank;
import java.util.Map;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.Setter;
import lombok.ToString;

@Getter
@Setter
@EqualsAndHashCode
@ToString
public class FunctionInvocation {
  @NotBlank private String function;
  private Map<String, String> params;
}
