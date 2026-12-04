package com.hbo.compact.cdc;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.hbo.compact.json.JsonPath;
import com.hbo.compact.property.LogsProperties;
import java.util.List;
import org.springframework.stereotype.Component;

/**
 * Calcule l'empreinte de la partie "métier" du message (logs.hash.include / exclude) et l'écrit
 * au chemin logs.paths.hash.
 *
 * <p>C'est cette empreinte que le CdcProcessor compare pour distinguer UPDATE et STASIS.
 */
@Component
public class MessageHasher {
  private final List<JsonPath> include;
  private final List<JsonPath> exclude;
  private final JsonPath hashPath;

  public MessageHasher(LogsProperties.Hash hash, CdcPaths paths) {
    this.include = hash.getInclude().stream().map(JsonPath::of).toList();
    this.exclude = hash.getExclude().stream().map(JsonPath::of).toList();
    this.hashPath = paths.hash();
  }

  /** Ajoute l'empreinte au message (modification sur place) et le renvoie. */
  public JsonNode addHash(JsonNode node) {
    if (node == null) return null;
    hashPath.put(node, CanonicalHash.of(hashedPart(node)));
    return node;
  }

  /** Partie du message prise en compte dans l'empreinte. */
  JsonNode hashedPart(JsonNode node) {
    if (include.isEmpty() && exclude.isEmpty()) {
      return node; // cas courant : aucune copie
    }
    JsonNode part;
    if (include.isEmpty()) {
      part = node.deepCopy();
    } else {
      part = JsonNodeFactory.instance.objectNode();
      for (JsonPath path : include) {
        path.set(part, path.read(node)); // référence, pas de copie
      }
    }
    if (!exclude.isEmpty()) {
      if (!include.isEmpty()) part = part.deepCopy(); // ne pas modifier le message d'origine
      for (JsonPath path : exclude) {
        path.remove(part);
      }
    }
    return part;
  }
}
