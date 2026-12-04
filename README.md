# kstream-compact

Service Spring Boot / Kafka Streams qui transforme un flux de snapshots JSON en événements de changement (`INSERT`, `UPDATE`, `DELETE`, `EXPIRE`) et supprime les doublons et republications identiques.

## Pipeline

```
input -> filtre -> Keep -> formatage clé -> DeduplicationProcessor -> hash -> CdcProcessor -> lineage -> output
```

Explication détaillée, améliorations possibles et architecture cible : [docs/ANALYSE.md](docs/ANALYSE.md).

## Build

Java 21 requis.

```
mvn clean package
java -jar target/kstream-compact-4.1.1-exec.jar
```

Configuration : `src/main/resources/application.yml` (préfixes `topics`, `processors`, `filter`, `keep`, `key-formatters`, `logs`, `databus-metadata`).
