package com.hbo.compact.keyformatter;

import static java.lang.String.format;

import com.hbo.compact.keyformatter.functions.KeyFormatter;
import java.util.List;
import java.util.function.UnaryOperator;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class KeyFormatterMapper {

  private final List<KeyFormatter> keyFormatters;

  public UnaryOperator<String> toFunction(FunctionInvocation functionInvocation) {
    var formatter = invoke(keyFormatters, functionInvocation);
    return formatter.getFunction(functionInvocation.getParams());
  }

  private static KeyFormatter invoke(
      List<KeyFormatter> candidates, FunctionInvocation functionInvocation) {
    return candidates.stream()
        .filter(f -> functionInvocation.getFunction().equals(f.getKey()))
        .findFirst()
        .orElseThrow(
            () ->
                new IllegalStateException(
                    format(
                        "Unable to invoke function from %s.", functionInvocation.getFunction())));
  }
}
