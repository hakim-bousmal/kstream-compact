package com.hbo.compact.keyformatter.functions;

import java.util.Map;
import java.util.function.UnaryOperator;
import org.springframework.stereotype.Component;

@Component
public class ToLowerCase implements KeyFormatter {

  @Override
  public String getKey() {
    return "toLowerCase";
  }

  @Override
  public UnaryOperator<String> getFunction(Map<String, String> params) {
    return String::toLowerCase;
  }
}
