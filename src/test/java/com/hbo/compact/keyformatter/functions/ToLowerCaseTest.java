package com.hbo.compact.keyformatter.functions;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Map;
import org.junit.jupiter.api.Test;

class ToLowerCaseTest {

  private final ToLowerCase formatter = new ToLowerCase();

  @Test
  void shouldConvertToLowerCase() {
    assertEquals("key", formatter.getFunction(Map.of()).apply("KEY"));
  }
}
