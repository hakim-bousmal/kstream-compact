package com.hbo.compact.serde;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.connect.json.JsonDeserializer;
import org.apache.kafka.connect.json.JsonSerializer;

public class AppSerdes {
  public static Serde<String> getStringSerde() {
    return Serdes.String();
  }

  public static Serde<JsonNode> getJsonNodeSerde() {
    Serializer<JsonNode> jsonSerializer = new JsonSerializer();
    Deserializer<JsonNode> jsonDeserializer = new JsonDeserializer();
    return Serdes.serdeFrom(jsonSerializer, jsonDeserializer);
  }
}
