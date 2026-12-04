package com.hbo.compact.topology;

import static com.hbo.compact.common.JsonNodeHashing.withHash;
import static com.hbo.compact.service.databus.DatabusMetadata.setFlowName;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.hbo.compact.cdc.CdcMetricsReporter;
import com.hbo.compact.keyformatter.KeyFormatterComposer;
import com.hbo.compact.processor.CdcProcessor;
import com.hbo.compact.processor.DeduplicationProcessor;
import com.hbo.compact.processor.DeduplicationProcessor.DeduplicationState;
import com.hbo.compact.property.*;
import com.hbo.compact.serde.AppSerdes;
import com.hbo.compact.service.FilterValuesAnyMatch;
import com.hbo.compact.service.Keep;
import com.hbo.compact.service.databus.SetDatabusEventLineage;
import java.time.Clock;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.state.Stores;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.support.serializer.JsonSerde;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class CdcTopology {
  public static final Serde<String> STRING_SERDE = AppSerdes.getStringSerde();
  public static final Serde<JsonNode> JSON_NODE_SERDE = AppSerdes.getJsonNodeSerde();

  private final TopicsProperties topicsProperties;
  private final LogsProperties.Hash hashProperties;
  private final ProcessorsProperties processorsProperties;
  private final KeyFormattersProperties keyFormattersProperties;
  private final DatabusMetadataProperties databusMetadataProperties;
  private final SetDatabusEventLineage setDatabusEventLineage;
  private final Keep keep;
  private final FilterValuesAnyMatch filterValuesAnyMatch;
  private final Clock clock;
  private final KeyFormatterComposer composer;
  private final CdcMetricsReporter reporter;

  @Autowired
  void process(StreamsBuilder streamsBuilder) {
    String inputTopicName = topicsProperties.getInputTopic();
    String outputTopicName = topicsProperties.getOutputTopic();
    String CDC_STORE_NAME = topicsProperties.getCdcStore();
    String DEDUPLICATION_STORE_NAME = topicsProperties.getDeduplicationStore();

    var cdcStoreBuilder =
        Stores.keyValueStoreBuilder(
            Stores.persistentKeyValueStore(CDC_STORE_NAME), STRING_SERDE, JSON_NODE_SERDE);

    var deduplicationStoreBuilder =
        Stores.keyValueStoreBuilder(
            Stores.persistentKeyValueStore(DEDUPLICATION_STORE_NAME),
            STRING_SERDE,
            new JsonSerde<>(new TypeReference<DeduplicationState<JsonNode>>() {}));

    streamsBuilder.addStateStore(cdcStoreBuilder).addStateStore(deduplicationStoreBuilder);

    streamsBuilder.stream(
            inputTopicName,
            Consumed.with(STRING_SERDE, JSON_NODE_SERDE).withName("consume_input_as_stream"))
        .filter(filterValuesAnyMatch::isValid, Named.as("filter_values_any_match"))
        .mapValues(keep::filterFields, Named.as("keep_only_used_fields"))
        .selectKey(
            (k, v) -> composer.compose(keyFormattersProperties.getKeyFormatters()).apply(k),
            Named.as("format_key"))
        .process(
            () ->
                new DeduplicationProcessor(
                    DEDUPLICATION_STORE_NAME, processorsProperties.getDeduplication()),
            Named.as("deduplicate_processor"),
            DEDUPLICATION_STORE_NAME)
        .mapValues(
            v -> withHash(hashProperties.getInclude(), hashProperties.getExclude()).apply(v),
            Named.as("hash_message"))
        .process(
            () ->
                new CdcProcessor(
                    CDC_STORE_NAME, reporter, processorsProperties.getExpiration(), clock),
            Named.as("cdc_processor"),
            CDC_STORE_NAME)
        .mapValues(
            setDatabusEventLineage.getFunction()::apply, Named.as("set_databus_event_lineage"))
        .mapValues(
            setFlowName(databusMetadataProperties.getFlowName())::apply,
            Named.as("set_flow_name_suffix"))
        .to(
            outputTopicName,
            Produced.with(STRING_SERDE, JSON_NODE_SERDE).withName("produce_stream"));
  }
}
