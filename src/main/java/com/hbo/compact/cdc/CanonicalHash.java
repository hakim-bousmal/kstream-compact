package com.hbo.compact.cdc;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.JsonNode;
import com.hbo.compact.json.Json;
import java.io.IOException;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.io.UncheckedIOException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;

/**
 * Empreinte SHA3-256 (hexadécimal majuscule) de la forme canonique d'un JSON : clés d'objets
 * triées récursivement, donc indépendante de l'ordre des champs.
 *
 * <p>Produit exactement la même valeur que l'ancien ChangeDetector.computeHash, mais sans
 * reconstruire un arbre canonique ni une String : le JSON trié est écrit directement dans le
 * digest.
 */
public final class CanonicalHash {
  private static final HexFormat HEX = HexFormat.of().withUpperCase();
  private static final ThreadLocal<MessageDigest> DIGEST =
      ThreadLocal.withInitial(CanonicalHash::newDigest);

  private CanonicalHash() {}

  public static String of(JsonNode node) {
    MessageDigest digest = DIGEST.get();
    digest.reset();
    // générateur texte + encodage UTF-8 : mêmes octets que l'ancien toString().getBytes(UTF_8),
    // y compris pour les caractères hors BMP (emoji) que le générateur binaire échapperait.
    try (JsonGenerator generator =
        Json.MAPPER.getFactory().createGenerator(new OutputStreamWriter(new DigestSink(digest), StandardCharsets.UTF_8))) {
      writeCanonical(node, generator);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return HEX.formatHex(digest.digest());
  }

  private static void writeCanonical(JsonNode node, JsonGenerator generator) throws IOException {
    if (node.isObject()) {
      var names = new ArrayList<String>(node.size());
      node.fieldNames().forEachRemaining(names::add);
      Collections.sort(names);
      generator.writeStartObject();
      for (String name : names) {
        JsonNode child = node.get(name);
        generator.writeFieldName(name);
        writeCanonical(child, generator);
      }
      generator.writeEndObject();
    } else if (node.isArray()) {
      generator.writeStartArray();
      for (JsonNode item : node) {
        writeCanonical(item, generator);
      }
      generator.writeEndArray();
    } else {
      Json.MAPPER.writeTree(generator, node);
    }
  }

  private static MessageDigest newDigest() {
    try {
      return MessageDigest.getInstance("SHA3-256");
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  /** Flux qui alimente le digest sans rien stocker. */
  private static final class DigestSink extends OutputStream {
    private final MessageDigest digest;

    DigestSink(MessageDigest digest) {
      this.digest = digest;
    }

    @Override
    public void write(int b) {
      digest.update((byte) b);
    }

    @Override
    public void write(byte[] b, int off, int len) {
      digest.update(b, off, len);
    }
  }
}
