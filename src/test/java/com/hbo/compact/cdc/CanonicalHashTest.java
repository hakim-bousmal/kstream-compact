package com.hbo.compact.cdc;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.Test;

/** Garantit que la nouvelle empreinte est identique à l'ancienne (pas de faux UPDATE au déploiement). */
class CanonicalHashTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();

  @ParameterizedTest
  @ValueSource(
      strings = {
        "{}",
        "{\"id\":1,\"name\":\"Alice\",\"active\":true}",
        "{\"b\":{\"z\":1,\"a\":[3,{\"y\":null,\"x\":\"é\\u00e8\\\"\\n\"}]},\"a\":1.50,\"c\":-0.0}",
        "{\"big\":12345678901234567890,\"small\":1e-7,\"neg\":-42,\"list\":[],\"obj\":{}}",
        "{\"user\":{\"id\":\"u1\",\"domain\":\"CORP\"},\"inventory\":{\"asset\":{\"tags\":[\"x\",\"y\"]}},\"emoji\":\"\\uD83D\\uDE00\"}"
      })
  void same_hash_as_legacy_implementation(String json) throws Exception {
    JsonNode node = MAPPER.readTree(json);
    assertThat(CanonicalHash.of(node)).isEqualTo(legacyHash(node));
  }

  @Test
  void ignores_field_order() throws Exception {
    assertThat(CanonicalHash.of(MAPPER.readTree("{\"id\":1,\"name\":\"Alice\"}")))
        .isEqualTo(CanonicalHash.of(MAPPER.readTree("{\"name\":\"Alice\",\"id\":1}")));
  }

  @Test
  void detects_value_change() throws Exception {
    assertThat(CanonicalHash.of(MAPPER.readTree("{\"name\":\"Alice\"}")))
        .isNotEqualTo(CanonicalHash.of(MAPPER.readTree("{\"name\":\"Bob\"}")));
  }

  @Test
  void missing_node_child_is_ignored_like_legacy() {
    ObjectNode node = JsonNodeFactory.instance.objectNode();
    node.put("a", 1);
    node.set("missing", MAPPER.missingNode());
    assertThat(CanonicalHash.of(node)).isEqualTo(legacyHash(node));
  }

  // ---- copie de l'ancien ChangeDetector.computeHash, référence de non-régression
  private static String legacyHash(JsonNode node) {
    try {
      byte[] bytes = canonicalize(node).toString().getBytes(StandardCharsets.UTF_8);
      return HexFormat.of().withUpperCase().formatHex(MessageDigest.getInstance("SHA3-256").digest(bytes));
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  private static JsonNode canonicalize(JsonNode node) {
    if (node == null || node.isNull() || node.isMissingNode() || node.isValueNode()) return node;
    if (node.isArray()) {
      ArrayNode array = JsonNodeFactory.instance.arrayNode();
      node.forEach(item -> array.add(canonicalize(item)));
      return array;
    }
    ObjectNode object = JsonNodeFactory.instance.objectNode();
    var names = new ArrayList<String>();
    node.fieldNames().forEachRemaining(names::add);
    Collections.sort(names);
    names.forEach(name -> object.set(name, canonicalize(node.get(name))));
    return object;
  }
}