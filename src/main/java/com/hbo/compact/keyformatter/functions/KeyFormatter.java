package com.hbo.compact.keyformatter.functions;

import java.util.Map;
import java.util.function.UnaryOperator;

public interface KeyFormatter {
  default UnaryOperator<String> getIdentity() {
    return UnaryOperator.identity();
  }

  String getKey();

  UnaryOperator<String> getFunction(Map<String, String> params);
}
