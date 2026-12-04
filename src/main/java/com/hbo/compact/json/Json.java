package com.hbo.compact.json;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;

/** ObjectMapper partagé (thread-safe) et conversions JSON <-> octets. */
public final class Json {
  public static final ObjectMapper MAPPER = new ObjectMapper();

  private Json() {}

  public static byte[] toBytes(JsonNode node) {
    try {
      return MAPPER.writeValueAsBytes(node);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  public static JsonNode fromBytes(byte[] bytes) {
    try {
      return MAPPER.readTree(bytes);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  /**
   * Taille en octets (UTF-8) de la forme sérialisée, sans construire de String. Passe par un
   * Writer pour compter exactement comme l'ancien {@code node.toString().getBytes()}.
   */
  public static long serializedSize(JsonNode node) {
    var counter = new CountingOutputStream();
    try {
      var writer = new OutputStreamWriter(counter, StandardCharsets.UTF_8);
      MAPPER.writeValue(writer, node);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return counter.count;
  }

  private static final class CountingOutputStream extends OutputStream {
    private long count;

    @Override
    public void write(int b) {
      count++;
    }

    @Override
    public void write(byte[] b, int off, int len) {
      count += len;
    }
  }
}
