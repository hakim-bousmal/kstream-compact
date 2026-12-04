package com.hbo.compact.benchmark;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.connect.json.JsonDeserializer;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

/**
 * Banc "batch du soir" sur un vrai broker Kafka (embarqué) et un vrai KafkaStreams.
 *
 * <p>Pourquoi pas TopologyTestDriver : il committe (donc flushe RocksDB) après chaque message,
 * ce qui n'arrive pas en production et écrase toute mesure.
 *
 * <p>Durées réduites pour que le test tienne en quelques minutes (même logique) : fenêtre de
 * déduplication 20 s (au lieu de 20 min), ponctuation dédup 5 s, ponctuation d'expiration 30 s.
 *
 * <p>Lancement : {@code mvn test -Dsurefire.excludedGroups= -Dgroups=benchmark -Dbench.label=xxx
 * -Dbench.keys=1000000}
 */
@Tag("benchmark")
class NightlyBatchBenchmarkTest {
  private static final int PARTITIONS = 4;
  private static final Duration QUIET = Duration.ofSeconds(10);
  private static final Duration MIN_WAIT_AFTER_INGEST = Duration.ofSeconds(28); // fenêtre + ponct.

  record Phase(
      long events, double seconds, double cpuSeconds, long allocatedMb, Map<?, Long> outputs) {}

  @Test
  void nightly_batch() throws Exception {
    int keys = Integer.parseInt(System.getProperty("bench.keys", "1000000"));
    String label = System.getProperty("bench.label", "run");
    Path stateDir = Files.createTempDirectory("bench-state");
    String appId = "bench-" + label + "-" + UUID.randomUUID();

    var broker =
        new EmbeddedKafkaKraftBroker(1, PARTITIONS, BenchmarkTopologyFactory.INPUT, BenchmarkTopologyFactory.OUTPUT);
    // compaction désactivée : inutile pour la mesure et instable sous Windows (verrous de fichiers)
    broker.brokerProperty("log.cleaner.enable", "false");
    broker.afterPropertiesSet();
    String bootstrap = broker.getBrokersAsString();

    // Horloge fixe pour la lignée (sorties déterministes), proche des données.
    Clock clock = Clock.fixed(BenchmarkDataset.NIGHT_2.plus(Duration.ofHours(2)), ZoneOffset.UTC);

    var digest = new OutputDigest();
    var stop = new AtomicBoolean();
    Thread consumerThread = startOutputConsumer(bootstrap, digest, stop);

    var streamsProps = new Properties();
    streamsProps.put(StreamsConfig.APPLICATION_ID_CONFIG, appId);
    streamsProps.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    streamsProps.put(StreamsConfig.STATE_DIR_CONFIG, stateDir.toString());
    streamsProps.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, PARTITIONS);

    var phases = new LinkedHashMap<String, Phase>();
    long stateBytes;
    try (var streams = new KafkaStreams(BenchmarkTopologyFactory.build(clock), streamsProps);
        var producer = producer(bootstrap);
        var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
      streams.start();
      waitUntil(() -> streams.state() == KafkaStreams.State.RUNNING, Duration.ofMinutes(2));

      var meter = new Meter();
      phases.put("nuit 1 - ingestion", ingest(BenchmarkDataset.night1(keys), producer, admin, appId, digest, meter));
      phases.put("nuit 1 - émissions (fin fenêtre)", drain(digest, meter));
      phases.put("veille 60 s (ponctuations)", idle(Duration.ofSeconds(60), digest, meter));
      phases.put("nuit 2 - ingestion", ingest(BenchmarkDataset.night2(keys), producer, admin, appId, digest, meter));
      phases.put("nuit 2 - émissions (fin fenêtre)", drain(digest, meter));
      phases.forEach((name, phase) -> System.out.println("[bench] fin " + name));
      stateBytes = folderSize(stateDir);
    } finally {
      stop.set(true);
      consumerThread.join();
      try {
        broker.destroy();
      } catch (RuntimeException e) { // Windows : fichiers encore verrouillés, sans effet sur la mesure
        System.out.println("[bench] arrêt du broker incomplet : " + e.getMessage());
      }
    }

    String report = report(label, keys, phases, digest, stateBytes);
    System.out.println(report);
    Path out = Path.of("target", "benchmark", label + ".md");
    Files.createDirectories(out.getParent());
    Files.writeString(out, report);

    assertThat(digest.total()).isPositive();
  }

  // ---------------------------------------------------------------- phases

  private Phase ingest(
      Stream<BenchmarkDataset.Event> events,
      KafkaProducer<String, byte[]> producer,
      Admin admin,
      String appId,
      OutputDigest digest,
      Meter meter)
      throws Exception {
    var before = digest.snapshot();
    meter.start();
    long[] count = {0};
    events.forEach(
        e -> {
          producer.send(new ProducerRecord<>(BenchmarkTopologyFactory.INPUT, e.key(), e.value()));
          count[0]++;
        });
    producer.flush();
    long deadline = System.nanoTime() + Duration.ofHours(4).toNanos();
    long lag;
    long lastLog = System.nanoTime();
    while ((lag = inputLag(admin, appId)) != 0) {
      if (System.nanoTime() > deadline) throw new IllegalStateException("ingestion > 4 h, lag " + lag);
      if (System.nanoTime() - lastLog > 60_000_000_000L) {
        lastLog = System.nanoTime();
        System.out.printf("[bench] %s lag=%d sorties=%d%n", java.time.LocalTime.now().withNano(0), lag, digest.total());
      }
      Thread.sleep(500); // granularité de mesure : 0,5 s
    }
    return meter.stop(count[0], digest.diff(before));
  }

  /** Attend la fin des émissions déclenchées par la fenêtre de déduplication. */
  private Phase drain(OutputDigest digest, Meter meter) throws InterruptedException {
    var before = digest.snapshot();
    meter.start();
    long start = System.nanoTime();
    long lastTotal = -1;
    long lastChange = System.nanoTime();
    while (true) {
      Thread.sleep(200);
      long total = digest.total();
      if (total != lastTotal) {
        lastTotal = total;
        lastChange = System.nanoTime();
      }
      boolean windowPassed = System.nanoTime() - start > MIN_WAIT_AFTER_INGEST.toNanos();
      if (windowPassed && System.nanoTime() - lastChange > QUIET.toNanos()) break;
    }
    // le temps utile s'arrête à la dernière sortie reçue
    return meter.stopAt(lastChange, 0, digest.diff(before));
  }

  private Phase idle(Duration d, OutputDigest digest, Meter meter) throws InterruptedException {
    var before = digest.snapshot();
    meter.start();
    Thread.sleep(d.toMillis());
    return meter.stop(0, digest.diff(before));
  }

  // ---------------------------------------------------------------- mesures

  /** Temps, CPU du process, octets alloués par les threads Kafka Streams. */
  static final class Meter {
    private long t0;
    private long cpu0;
    private long alloc0;

    void start() {
      t0 = System.nanoTime();
      cpu0 = processCpu();
      alloc0 = streamThreadsAllocated();
    }

    Phase stop(long events, Map<?, Long> outputs) {
      return stopAt(System.nanoTime(), events, outputs);
    }

    Phase stopAt(long endNanos, long events, Map<?, Long> outputs) {
      return new Phase(
          events,
          (endNanos - t0) / 1e9,
          (processCpu() - cpu0) / 1e9,
          (streamThreadsAllocated() - alloc0) / 1_000_000,
          outputs);
    }

    private static long processCpu() {
      return ((com.sun.management.OperatingSystemMXBean)
              ManagementFactory.getOperatingSystemMXBean())
          .getProcessCpuTime();
    }

    private static long streamThreadsAllocated() {
      var bean = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
      return Thread.getAllStackTraces().keySet().stream()
          .filter(t -> t.getName().contains("StreamThread"))
          .mapToLong(t -> Math.max(0, bean.getThreadAllocatedBytes(t.threadId())))
          .sum();
    }
  }

  // ---------------------------------------------------------------- kafka

  private static KafkaProducer<String, byte[]> producer(String bootstrap) {
    var p = new Properties();
    p.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    p.put(ProducerConfig.LINGER_MS_CONFIG, 10);
    p.put(ProducerConfig.BATCH_SIZE_CONFIG, 256 * 1024);
    p.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 256L * 1024 * 1024);
    return new KafkaProducer<>(p, new StringSerializer(), new ByteArraySerializer());
  }

  private static Thread startOutputConsumer(String bootstrap, OutputDigest digest, AtomicBoolean stop) {
    var p = new Properties();
    p.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    p.put(ConsumerConfig.GROUP_ID_CONFIG, "bench-reader-" + UUID.randomUUID());
    p.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    p.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 5000);
    Thread t =
        new Thread(
            () -> {
              try (var consumer =
                  new KafkaConsumer<String, JsonNode>(p, new StringDeserializer(), new JsonDeserializer())) {
                consumer.subscribe(List.of(BenchmarkTopologyFactory.OUTPUT));
                while (!stop.get()) {
                  for (var r : consumer.poll(Duration.ofMillis(200))) {
                    digest.accept(r.key(), r.value());
                  }
                }
              }
            },
            "bench-output-reader");
    t.start();
    return t;
  }

  private static long inputLag(Admin admin, String appId) {
    try {
      var committed =
          admin.listConsumerGroupOffsets(appId).partitionsToOffsetAndMetadata().get();
      var partitions =
          Stream.iterate(0, i -> i < PARTITIONS, i -> i + 1)
              .map(i -> new TopicPartition(BenchmarkTopologyFactory.INPUT, i))
              .collect(Collectors.toMap(tp -> tp, tp -> OffsetSpec.latest()));
      var ends = admin.listOffsets(partitions).all().get();
      long lag = 0;
      for (var e : ends.entrySet()) {
        var c = committed.get(e.getKey());
        lag += e.getValue().offset() - (c == null ? 0 : c.offset());
      }
      return lag;
    } catch (Exception e) {
      return Long.MAX_VALUE;
    }
  }

  private static void waitUntil(java.util.function.BooleanSupplier condition, Duration timeout)
      throws InterruptedException {
    long deadline = System.nanoTime() + timeout.toNanos();
    while (!condition.getAsBoolean()) {
      if (System.nanoTime() > deadline) throw new IllegalStateException("timeout");
      Thread.sleep(200);
    }
  }

  // ---------------------------------------------------------------- rapport

  private static String report(
      String label, int keys, Map<String, Phase> phases, OutputDigest digest, long stateBytes) {
    var sb = new StringBuilder();
    sb.append("# Benchmark ").append(label).append(" (").append(String.format("%,d", keys)).append(" clés)\n\n");
    sb.append("| Phase | Entrées | Durée (s) | Débit (evt/s) | CPU process (s) | Alloué threads streams (Mo) | Sorties |\n");
    sb.append("|---|---:|---:|---:|---:|---:|---|\n");
    double cpu = 0;
    long alloc = 0;
    for (var e : phases.entrySet()) {
      var p = e.getValue();
      cpu += p.cpuSeconds();
      alloc += p.allocatedMb();
      sb.append(String.format(
          "| %s | %,d | %.1f | %s | %.1f | %,d | %s |%n",
          e.getKey(),
          p.events(),
          p.seconds(),
          p.events() == 0 ? "-" : String.format("%,.0f", p.events() / p.seconds()),
          p.cpuSeconds(),
          p.allocatedMb(),
          p.outputs()));
    }
    sb.append(String.format("| **Total** | | | | **%.1f** | **%,d** | |%n%n", cpu, alloc));
    sb.append("Sorties totales : ").append(digest.snapshot()).append("\n\n");
    sb.append(String.format("Taille des state stores sur disque (fin) : %,.1f Mo%n%n", stateBytes / 1e6));
    sb.append("Empreinte de sortie : `").append(digest.fingerprint()).append("`\n");
    return sb.toString();
  }

  private static long folderSize(Path dir) throws IOException {
    try (var files = Files.walk(dir)) {
      return files.filter(Files::isRegularFile).mapToLong(p -> p.toFile().length()).sum();
    }
  }
}
