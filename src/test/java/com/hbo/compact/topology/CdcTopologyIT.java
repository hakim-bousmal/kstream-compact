package com.hbo.compact.topology;

import static com.hbo.compact.cdc.CdcMessageBridge.STATUS_PATH;
import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.hbo.compact.TestConfig;
import com.hbo.compact.YamlPropertySourceFactory;
import com.hbo.compact.cdc.CdcMessageBridge;
import com.hbo.compact.cdc.ChangeEventType;
import com.hbo.compact.serde.AppSerdes;
import com.hbo.compact.service.FilterValuesAnyMatch;
import com.hbo.compact.service.Keep;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.junit.jupiter.SpringExtension;

@TestPropertySource(
    locations = {"classpath:application-test.yml"},
    factory = YamlPropertySourceFactory.class)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@ExtendWith(SpringExtension.class)
@EnableConfigurationProperties
@ContextConfiguration(
    classes = {
      TestConfig.class,
      CdcTopology.class,
      Keep.class,
      FilterValuesAnyMatch.class,
      CdcMessageBridge.class
    })
class CdcTopologyIT {

  private static final String INPUT_TOPIC_NAME = "input-topic";
  private static final String OUTPUT_TOPIC_NAME = "output-topic";
  private static final Serde<String> STRING_SERDE = AppSerdes.getStringSerde();
  private static final Serde<JsonNode> JSON_NODE_SERDE = AppSerdes.getJsonNodeSerde();

  @Autowired private StreamsBuilder streamsBuilder;
  @Autowired private Clock clock;

  private TopologyTestDriver topologyTestDriver;
  private TestInputTopic<String, JsonNode> inputTopic;
  private TestOutputTopic<String, JsonNode> outputTopic;

  @BeforeEach
  void setUp() {
    Properties props = new Properties();
    props.put(StreamsConfig.APPLICATION_ID_CONFIG, "test");
    props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, STRING_SERDE.getClass().getName());
    props.put(
        StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, JSON_NODE_SERDE.getClass().getName());
    props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");

    Topology topology = streamsBuilder.build();
    topologyTestDriver = new TopologyTestDriver(topology, props, clock.instant());

    inputTopic =
        topologyTestDriver.createInputTopic(
            INPUT_TOPIC_NAME, STRING_SERDE.serializer(), JSON_NODE_SERDE.serializer());
    outputTopic =
        topologyTestDriver.createOutputTopic(
            OUTPUT_TOPIC_NAME, STRING_SERDE.deserializer(), JSON_NODE_SERDE.deserializer());

    topologyTestDriver.producedTopicNames().forEach(System.out::println);
  }

  @AfterEach
  void tearDown() {
    topologyTestDriver.close();
  }

  @Test
  void appProcessor_WHEN_sending_keys_THEN_produce_latest_message_of_each_distinct_key() {
    var frequency = 10L;
    var modulo = 5;
    var nbOfMsg = 500;
    var now = clock.instant();

    var kMessages =
        LongStream.range(0, nbOfMsg)
            .mapToObj(
                i ->
                    new KMessage(
                        String.valueOf(i % modulo),
                        now.plus(Duration.ofMinutes(i * frequency)).toString()))
            .toList();

    kMessages.forEach(m -> inputTopic.pipeInput(m.id(), m.node(), getInstant(m.node())));
    IntStream.range(0, 24).forEach(i -> topologyTestDriver.advanceWallClockTime(Duration.ofHours(1)));

    var results = outputTopic.readKeyValuesToList();
    results.forEach(
        r -> {
          assertThat(r.value.at("/databus").isObject()).isTrue();
          assertThat(r.value.at("/hr").isObject()).isTrue();
          assertThat(r.value.at("/inventory/asset/name").asText()).isNotBlank();
          assertThat(r.value.at("/inventory/asset/ip").asText()).isNotBlank();
          assertThat(r.value.at("/inventory/asset/other").textValue()).isNull();
        });

    assertThat(results.size()).isEqualTo(modulo);
  }

  @Test
  void appProcessor_WHEN_DELETE_AND_INSERT_THEN_get_msg() {
    var size = 10;
    var now = clock.instant();

    IntStream.range(0, size)
        .mapToObj(
            i -> new KMessage(String.valueOf(i), now.minus(Duration.ofDays(30)).toString()))
        .forEach(m -> inputTopic.pipeInput(m.id(), m.node()));
    topologyTestDriver.advanceWallClockTime(Duration.ofHours(24));

    var results = outputTopic.readKeyValuesToList();
    assertThat(results.size()).isEqualTo(size * 3);

    Map<ChangeEventType, Long> groups =
        results.stream()
            .map(kv -> kv.value)
            .filter(Objects::nonNull)
            .collect(
                Collectors.groupingBy(
                    e -> ChangeEventType.valueOf(e.at("/cdc/status").textValue()),
                    Collectors.counting()));

    assertThat(groups.get(ChangeEventType.INSERT)).isEqualTo(size);
    assertThat(groups.get(ChangeEventType.EXPIRE)).isEqualTo(size);

    var newMsg = new KMessage("0", now.toString());
    inputTopic.pipeInput(newMsg.id(), newMsg.node());
    topologyTestDriver.advanceWallClockTime(Duration.ofHours(1));

    var newResults = outputTopic.readKeyValuesToList();
    assertThat(newResults).hasSize(1);
    assertThat(newResults.getFirst().value).isNotNull();
  }

  @Test
  void process_WHEN_receiving_tombstone_THEN_produce_them() {
    var nbOfMsg = 10;
    var advanceHoursTime = 24;

    var kMessages =
        IntStream.range(0, nbOfMsg)
            .mapToObj(i -> new KMessage(String.valueOf(i), clock.instant().toString()))
            .toList();
    kMessages.forEach(m -> inputTopic.pipeInput(m.id(), m.node(), getInstant(m.node())));
    topologyTestDriver.advanceWallClockTime(Duration.ofHours(advanceHoursTime));

    var msgSize =
        IntStream.range(0, nbOfMsg)
            .boxed()
            .peek(index -> inputTopic.pipeInput(String.valueOf(index), null))
            .toList()
            .size();
    topologyTestDriver.advanceWallClockTime(Duration.ofHours(advanceHoursTime));

    var results = outputTopic.readKeyValuesToList();

    var forceDeleted =
        results.stream()
            .map(kv -> kv.value)
            .filter(Objects::nonNull)
            .map(v -> v.at(STATUS_PATH))
            .map(JsonNode::asText)
            .filter(ChangeEventType.DELETE.name()::equals)
            .count();

    var tombstones = results.stream().map(kv -> kv.value).filter(Objects::isNull).count();

    assertThat(results.size()).isEqualTo(msgSize * 3);
    assertThat(forceDeleted).isEqualTo(msgSize);
    assertThat(tombstones).isEqualTo(msgSize);
  }

  private record KMessage(String id, JsonNode node) {
    KMessage(String id, String timestamp) {
      this(id, buildNode(id, timestamp));
    }

    private static JsonNode buildNode(String id, String timestamp) {
      ObjectNode node = JsonNodeFactory.instance.objectNode();
      node.withObject("/message").put("id", id);
      node.withObject("/hr/user").put("id", "USER_ID_" + id);
      node.withObject("/inventory/asset")
          .put("name", "INVENTORY_" + id)
          .put("ip", "DEFAULT_IP")
          .put("other", "OTHER");
      node.withObject("/databus/flow").put("name", "flowname");
      node.put("@timestamp", timestamp);
      return node;
    }
  }

  private static Instant getInstant(JsonNode node) {
    return Optional.ofNullable(node)
        .map(n -> n.at("/@timestamp"))
        .map(JsonNode::textValue)
        .map(DateTimeFormatter.ISO_OFFSET_DATE_TIME::parse)
        .map(OffsetDateTime::from)
        .map(OffsetDateTime::toInstant)
        .orElse(null);
  }
}
