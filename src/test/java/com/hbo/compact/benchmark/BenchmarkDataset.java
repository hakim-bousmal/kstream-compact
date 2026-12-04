package com.hbo.compact.benchmark;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.SplittableRandom;
import java.util.stream.Stream;

/**
 * Données du banc "batch du soir", au format de application-test.yml (user / inventory / hr).
 *
 * <ul>
 *   <li>Nuit 1 : N clés ; 2 % en rafale (deux versions), 1 % exclues par le filtre ("Server
 *       Chassis"), 1 % avec un timestamp vieux de 20 jours (expireront, rétention 15 j).
 *   <li>Nuit 2 : même snapshot ; 94 % inchangés (seuls les champs bruit lastLogin / raw /
 *       lastScan changent), 3 % modifiés, 1 % supprimés (tombstone), 1 % de nouvelles clés, 1 % en
 *       rafale.
 * </ul>
 */
final class BenchmarkDataset {
  static final Instant NIGHT_1 = Instant.parse("2026-12-01T23:00:00Z");
  static final Instant NIGHT_2 = NIGHT_1.plus(Duration.ofDays(1));

  private static final ObjectMapper MAPPER = new ObjectMapper();

  /** Un événement à injecter : clé et valeur JSON en octets (null = tombstone). */
  record Event(String key, byte[] value) {}

  private BenchmarkDataset() {}

  static Stream<Event> night1(int keys) {
    var random = new SplittableRandom(1);
    return Stream.iterate(0, i -> i < keys, i -> i + 1)
        .flatMap(
            i -> {
              var ts = timestamp(i);
              var good = event(i, "Full Name " + i, ts, random);
              if (i % 50 == 3) {
                return Stream.of(event(i, "Draft " + i, ts, random), good);
              }
              return Stream.of(good);
            });
  }

  static Stream<Event> night2(int keys) {
    var random = new SplittableRandom(2);
    return Stream.iterate(0, i -> i < keys + keys / 100, i -> i + 1)
        .flatMap(
            i -> {
              if (i >= keys) {
                return Stream.of(event(i, "New " + i, NIGHT_2, random));
              }
              int bucket = i % 100;
              if (bucket == 11) {
                return Stream.of(new Event(key(i), null));
              }
              if (bucket >= 20 && bucket < 23) {
                return Stream.of(event(i, "Renamed " + i, NIGHT_2, random));
              }
              var same = event(i, "Full Name " + i, timestamp(i), random);
              if (bucket == 41) {
                return Stream.of(event(i, "Draft2 " + i, timestamp(i), random), same);
              }
              return Stream.of(same);
            });
  }

  private static Instant timestamp(int i) {
    return i % 100 == 7 ? NIGHT_1.minus(Duration.ofDays(20)) : NIGHT_1.minusSeconds(i % 86_400);
  }

  static String key(int i) {
    return "key-" + i;
  }

  static Event event(int i, String name, Instant ts, SplittableRandom random) {
    ObjectNode node = MAPPER.createObjectNode();
    node.put("@timestamp", ts.toString());
    node.put("lastLogin", noise(random));
    node.put("raw", "source-line-" + random.nextInt());
    node.putObject("databus").putObject("flow").put("name", "dds-flow");

    ObjectNode user = node.putObject("user");
    user.put("id", "u" + i);
    user.put("domain", "CORP");

    ObjectNode inventory = node.putObject("inventory");
    ObjectNode app = inventory.putObject("application");
    app.put("alias", "APP-" + (i % 500));
    app.putObject("business").put("criticality", i % 4);
    app.put("code", "C" + (i % 500));
    app.put("code_computed", "CC" + (i % 500));
    app.put("computed2", "X" + (i % 9));
    app.putObject("operator").put("ou", "OU-" + (i % 50));
    app.put("operator_code", "OP" + (i % 50));
    app.putObject("owner").put("uid", "o" + (i % 2000));
    app.putObject("portfolio").put("operator", "PF-" + (i % 30));
    app.putObject("production").put("ou", "PROD-" + (i % 40));
    ObjectNode asset = inventory.putObject("asset");
    asset.put("category", i % 100 == 13 ? "Server Chassis" : "Virtual Machine");
    asset.putObject("department").put("value", "DEP-" + (i % 60));
    asset.put("environment", i % 3 == 0 ? "PROD" : "DEV");
    asset.put("fqdn", "host" + i + ".corp.example");
    asset.put("ip", "10." + (i >> 16 & 255) + "." + (i >> 8 & 255) + "." + (i & 255));
    asset.put("name", "host" + i);
    asset.put("os", "Linux");
    ObjectNode owner = asset.putObject("owner");
    owner.put("entity", "ENT-" + (i % 20));
    owner.put("name", "Owner " + (i % 2000));
    owner.put("reference", "REF-" + (i % 2000));
    asset.putObject("portfolio").put("owner", "PO-" + (i % 30));
    asset.put("status", "ACTIVE");
    asset.put("lastScan", noise(random));

    ObjectNode hr = node.putObject("hr");
    ObjectNode ou = hr.putObject("ou");
    ou.put("full_name", "Organisation unit " + (i % 300));
    ou.put("id", "OU" + (i % 300));
    ObjectNode ru = hr.putObject("user");
    ru.put("building_name", "Building " + (i % 40));
    ru.put("city", "City-" + (i % 1000));
    ru.put("continent", "Europe");
    ru.put("business_line", "IT");
    ru.put("country", "FR");
    ru.putObject("secteam").put("email", "secteam@example.com").put("group", "G" + (i % 10));
    ru.put("direct_email", "user" + i + "@example.com");
    ru.put("entity", "ENT-" + (i % 20));
    ru.put("first_name", "First" + i);
    ru.put("full_name", name);
    ru.put("group_email", "group" + (i % 100) + "@example.com");
    ru.put("id", "R" + i);
    ru.put("job_title", "Engineer");
    ru.put("last_name", "Last" + i);
    ru.put("legal_entity", "LE-" + (i % 15));
    ru.put("long_term_absence_indicator", false);
    ru.put("mail", "user" + i + "@example.com");
    ObjectNode manager = ru.putObject("manager");
    manager.put("full_name", "Manager " + (i % 5000));
    manager.put("id", "M" + (i % 5000));
    manager.put("mail", "manager" + (i % 5000) + "@example.com");
    ru.put("job_family", "Dev");
    ru.put("ou_id", "OU" + (i % 300));
    ru.put("principal_ou", "POU" + (i % 300));
    ru.put("second_ou", "SOU" + (i % 300));
    ru.put("assistant_id", "S" + (i % 1000));
    ru.put("status_group_id", "SG" + (i % 7));
    try {
      return new Event(key(i), MAPPER.writeValueAsBytes(node));
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }

  private static String noise(SplittableRandom random) {
    return Instant.ofEpochSecond(1_700_000_000L + random.nextInt(10_000_000)).toString();
  }
}
