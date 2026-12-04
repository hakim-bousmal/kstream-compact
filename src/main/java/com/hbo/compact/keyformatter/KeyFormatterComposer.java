package com.hbo.compact.keyformatter;

import java.util.List;
import java.util.function.UnaryOperator;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class KeyFormatterComposer {

  private final KeyFormatterMapper mapper;

  public UnaryOperator<String> compose(List<FunctionInvocation> functionInvocations) {
    if (functionInvocations == null || functionInvocations.isEmpty()) {
      return UnaryOperator.identity();
    }

    return functionInvocations.stream()
        .map(mapper::toFunction)
        .reduce(UnaryOperator.identity(), (a, b) -> a.andThen(b)::apply);
  }
}
