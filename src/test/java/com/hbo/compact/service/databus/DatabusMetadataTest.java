package com.hbo.compact.service.databus;

import static com.hbo.compact.service.databus.DatabusMetadata.setFlowName;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class DatabusMetadataTest {

  @ParameterizedTest
  @CsvSource({
    "inventory, inventory_compact, inventory_compact",
    "hr_person, hr_person_copy, hr_person_copy",
    "dds, another, another"
  })
  void setFlowName_should_succeed(String initial, String other, String expected) {
    var node = JsonNodeFactory.instance.objectNode();
    node.withObject("/databus/flow").put("name", initial);

    JsonNode result = setFlowName(other).apply(node);

    assertThat(result.at("/databus/flow/name").asText()).isEqualTo(expected);
  }
}
