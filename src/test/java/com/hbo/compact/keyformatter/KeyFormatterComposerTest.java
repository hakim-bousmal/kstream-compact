package com.hbo.compact.keyformatter;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.when;

import java.util.Collections;
import java.util.List;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class KeyFormatterComposerTest {

  private static final String EVENT_KEY = "key";

  @Mock private KeyFormatterMapper mapper;

  @InjectMocks private KeyFormatterComposer composer;

  @Test
  void shouldComposeFunctionsInOrder() {
    var prefixFunction1 = functionInvocation("prefix1");
    var prefixFunction2 = functionInvocation("prefix2");
    var toLowerCaseFunction = functionInvocation("toLowerCase");

    when(mapper.toFunction(prefixFunction1)).thenReturn(s -> "PREFIX1" + s);
    when(mapper.toFunction(prefixFunction2)).thenReturn(s -> "PREFIX2" + s);
    when(mapper.toFunction(toLowerCaseFunction)).thenReturn(String::toLowerCase);

    UnaryOperator<String> composed =
        composer.compose(List.of(prefixFunction1, prefixFunction2, toLowerCaseFunction));

    assertEquals("prefix2prefix1key", composed.apply(EVENT_KEY));
  }

  @Test
  void shouldReturnIdentityWhenListEmpty() {
    UnaryOperator<String> composed = composer.compose(Collections.emptyList());

    assertEquals(EVENT_KEY, composed.apply(EVENT_KEY));
  }

  @Test
  void shouldPropagateMapperExceptionWhenUnknown() {
    var unknown = functionInvocation("unknown");
    when(mapper.toFunction(any())).thenThrow(new IllegalStateException("Unknown function"));

    assertThrows(IllegalStateException.class, () -> composer.compose(List.of(unknown)));
  }

  private static FunctionInvocation functionInvocation(String function) {
    var functionInvocation = new FunctionInvocation();
    functionInvocation.setFunction(function);
    return functionInvocation;
  }
}
