package com.hbo.compact.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.hbo.compact.json.JsonPath;
import com.hbo.compact.property.KeepProperties;
import java.util.List;
import org.springframework.stereotype.Component;

/** Ne garde du message que les champs listés dans keep.fields (liste blanche). */
@Component
public class Keep {
  private final List<JsonPath> fields;

  public Keep(KeepProperties keepProperties) {
    this.fields = keepProperties.getFields().stream().map(JsonPath::of).toList();
  }

  public JsonNode filterFields(JsonNode node) {
    if (node == null) return null;
    ObjectNode kept = JsonNodeFactory.instance.objectNode();
    for (JsonPath field : fields) {
      JsonNode value = field.read(node);
      if (!value.isMissingNode()) {
        field.set(kept, value);
      }
    }
    return kept;
  }
}
