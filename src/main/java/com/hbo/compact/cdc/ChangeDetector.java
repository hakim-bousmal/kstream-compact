package com.hbo.compact.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;

public class ChangeDetector {
  public static <T> boolean detectChanges(T previous, T current) {
    byte[] previousHash = getDigest(toCanonicalString(previous));
    byte[] currentHash = getDigest(toCanonicalString(current));
    return !Arrays.equals(previousHash, currentHash);
  }

  public static <T> String computeHash(T message) {
    return toHex(getDigest(toCanonicalString(message)));
  }

  private static byte[] getDigest(String message) {
    return newMessageDigest().digest(message.getBytes(StandardCharsets.UTF_8));
  }

  private static String toCanonicalString(Object message) {
    if (message instanceof JsonNode jsonNode) {
      return canonicalize(jsonNode).toString();
    }
    return String.valueOf(message);
  }

  private static JsonNode canonicalize(JsonNode node) {
    if (node == null || node.isNull() || node.isMissingNode() || node.isValueNode()) {
      return node;
    }

    if (node.isArray()) {
      ArrayNode canonicalArray = JsonNodeFactory.instance.arrayNode();
      node.forEach(item -> canonicalArray.add(canonicalize(item)));
      return canonicalArray;
    }

    ObjectNode canonicalObject = JsonNodeFactory.instance.objectNode();
    var fieldNames = new ArrayList<String>();
    node.fieldNames().forEachRemaining(fieldNames::add);
    Collections.sort(fieldNames);
    fieldNames.forEach(
        fieldName -> canonicalObject.set(fieldName, canonicalize(node.get(fieldName))));
    return canonicalObject;
  }

  private static String toHex(byte[] hash) {
    StringBuilder hexString = new StringBuilder();
    for (byte b : hash) {
      hexString.append(String.format("%02X", b));
    }
    return hexString.toString();
  }

  private static MessageDigest newMessageDigest() {
    try {
      return MessageDigest.getInstance("SHA3-256");
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }
}
