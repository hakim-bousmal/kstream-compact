# kstream-compact

Service Spring Boot / Kafka Streams qui transforme un flux de snapshots JSON en événements de changement (`INSERT`, `UPDATE`, `DELETE`, `EXPIRE`) et supprime les doublons et republications identiques.

## Pipeline

```
input -> filtre -> Keep -> formatage clé -> DeduplicationProcessor -> hash -> CdcProcessor -> lineage -> output
```

- Fonctionnement détaillé, cas d'usage et architecture cible : [docs/ANALYSE.md](docs/ANALYSE.md)
- Version améliorée comparée à l'origine (résultat, performance à 1 million de clés, lisibilité, déploiement) : [docs/COMPARAISON.md](docs/COMPARAISON.md)

## Banc de performance

```
mvn test -Dsurefire.excludedGroups= -Dgroups=benchmark -Dbench.keys=1000000 -Dbench.label=mon-run
```

Simule deux batchs nocturnes sur un broker Kafka embarqué. Le résultat est écrit dans `target/benchmark/mon-run.md`.

## Build

Java 21 requis.

```
mvn clean package
java -jar target/kstream-compact-4.1.1-exec.jar
```

Configuration : `src/main/resources/application.yml` (préfixes `topics`, `processors`, `filter`, `keep`, `key-formatters`, `logs`, `databus-metadata`).
