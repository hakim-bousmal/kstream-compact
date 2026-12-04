package com.hbo.compact.topology;

import com.fasterxml.jackson.databind.JsonNode;
import com.hbo.compact.cdc.CdcMetricsReporter;
import com.hbo.compact.cdc.CdcPaths;
import com.hbo.compact.cdc.MessageHasher;
import com.hbo.compact.keyformatter.KeyFormatterComposer;
import com.hbo.compact.processor.CdcProcessor;
import com.hbo.compact.processor.DeduplicationProcessor;
import com.hbo.compact.property.DatabusMetadataProperties;
import com.hbo.compact.property.KeyFormattersProperties;
import com.hbo.compact.property.ProcessorsProperties;
import com.hbo.compact.property.TopicsProperties;
import com.hbo.compact.serde.AppSerdes;
import com.hbo.compact.service.FilterValuesAnyMatch;
import com.hbo.compact.service.Keep;
import com.hbo.compact.service.databus.DatabusMetadata;
import com.hbo.compact.service.databus.SetDatabusEventLineage;
import com.hbo.compact.store.CdcState;
import com.hbo.compact.store.PendingState;
import java.time.Clock;
import java.util.function.UnaryOperator;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.state.Stores;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

/**
 * input -> filtre -> liste blanche -> (format de clé) -> dédoublonnage -> empreinte -> CDC ->
 * lignage databus -> nom de flux -> output.
 */
@Component
@RequiredArgsConstructor
public class CdcTopology {
  public static final Serde<String> STRING_SERDE = AppSerdes.getStringSerde();
  public static final Serde<JsonNode> JSON_NODE_SERDE = AppSerdes.getJsonNodeSerde();
  public static final String EXPIRY_INDEX_SUFFIX = "-expiry-index";
  public static final String EMIT_INDEX_SUFFIX = "-emit-index";

  private final TopicsProperties topics;
  private final ProcessorsProperties processors;
  private final KeyFormattersProperties keyFormatters;
  private final DatabusMetadataProperties databus;
  private final SetDatabusEventLineage lineage;
  private final Keep keep;
  private final FilterValuesAnyMatch filter;
  private final MessageHasher hasher;
  private final Clock clock;
  private final KeyFormatterComposer composer;
  private final CdcMetricsReporter reporter;
  private final CdcPaths paths;

  @Autowired
  void process(StreamsBuilder builder) {
    String cdcStore = topics.getCdcStore();
    String cdcIndex = cdcStore + EXPIRY_INDEX_SUFFIX;
    String dedupStore = topics.getDeduplicationStore();
    String dedupIndex = dedupStore + EMIT_INDEX_SUFFIX;

    builder
        .addStateStore(Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore(cdcStore), STRING_SERDE, CdcState.SERDE))
        .addStateStore(Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore(cdcIndex), Serdes.Bytes(), Serdes.ByteArray()))
        .addStateStore(Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore(dedupStore), STRING_SERDE, PendingState.SERDE))
        .addStateStore(Stores.keyValueStoreBuilder(Stores.persistentKeyValueStore(dedupIndex), Serdes.Bytes(), Serdes.ByteArray()));

    KStream<String, JsonNode> stream =
        builder.stream(topics.getInputTopic(), Consumed.with(STRING_SERDE, JSON_NODE_SERDE).withName("consume_input_as_stream"))
            .filter(filter::isValid, Named.as("filter_values_any_match"))
            .mapValues(keep::filterFields, Named.as("keep_only_used_fields"));

    var formatters = keyFormatters.getKeyFormatters();
    if (formatters != null && !formatters.isEmpty()) {
      UnaryOperator<String> formatKey = composer.compose(formatters); // composé une seule fois
      stream = stream.selectKey((k, v) -> formatKey.apply(k), Named.as("format_key"));
    }

    String flowName = databus.getFlowName();
    stream
        .process(() -> new DeduplicationProcessor(dedupStore, dedupIndex, processors.getDeduplication()),
            Named.as("deduplicate_processor"), dedupStore, dedupIndex)
        .mapValues(hasher::addHash, Named.as("hash_message"))
        .process(() -> new CdcProcessor(cdcStore, cdcIndex, reporter, processors.getExpiration(), clock, paths),
            Named.as("cdc_processor"), cdcStore, cdcIndex)
        .mapValues(lineage::apply, Named.as("set_databus_event_lineage"))
        .mapValues(v -> DatabusMetadata.setFlowName(v, flowName), Named.as("set_flow_name_suffix"))
        .to(topics.getOutputTopic(), Produced.with(STRING_SERDE, JSON_NODE_SERDE).withName("produce_stream"));
  }
}