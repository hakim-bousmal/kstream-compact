package com.hbo.compact.json;

import com.fasterxml.jackson.core.JsonPointer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * Chemin JSON (JSON Pointer) compilé une seule fois au démarrage.
 *
 * <p>Remplace les anciens helpers de JsonNodeExtensions, qui recompilaient le pointeur (regex +
 * parsing) à chaque message. Les écritures sont faites sur place et créent les objets
 * intermédiaires manquants.
 */
public record JsonPath(String expression, JsonPointer pointer, JsonPointer parent, String property) {

  public static JsonPath of(String expression) {
    String normalized = expression.endsWith("/") ? expression.substring(0, expression.length() - 1) : expression;
    JsonPointer pointer = JsonPointer.compile(normalized);
    return new JsonPath(expression, pointer, pointer.head(), pointer.last().getMatchingProperty());
  }

  /** Valeur au chemin (MissingNode si absente). */
  public JsonNode read(JsonNode root) {
    return root.at(pointer);
  }

  /** Texte au chemin, ou null si absent / non textuel. */
  public String readText(JsonNode root) {
    return root.at(pointer).textValue();
  }

  public void put(JsonNode root, String value) {
    root.withObject(parent).put(property, value);
  }

  public void set(JsonNode root, JsonNode value) {
    root.withObject(parent).set(property, value);
  }

  /**
   * Supprime le champ puis les objets parents devenus vides (même comportement que l'ancien
   * removeAtPath / recRemoveMissingNodes).
   */
  public void remove(JsonNode root) {
    root.withObject(parent).remove(property);
    removeEmptyParents(expression, root);
  }

  private static void removeEmptyParents(String path, JsonNode root) {
    var head = path.substring(0, path.lastIndexOf('/'));
    var propertyName = path.substring(path.lastIndexOf('/') + 1);
    if (root.at(path).isEmpty()) {
      if (head.isBlank()) {
        ((ObjectNode) root).remove(propertyName);
      } else {
        root.withObject(head).remove(propertyName);
        removeEmptyParents(head, root);
      }
    }
  }
}
