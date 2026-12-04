# Version d'origine vs version améliorée

Ce document compare les deux versions du service sur trois axes : **résultat** (aucune régression), **performance** (banc à 1 million de clés), **lisibilité et bonnes pratiques**. Il explique aussi ce qui a changé et comment le déployer.

- Version d'origine : branche `main`
- Version améliorée : branche `perf/improvements`

---

## 1. En bref

| | Origine | Améliorée | Gain |
|---|---:|---:|---:|
| Sortie produite (banc 20 000 clés) | empreinte `e111ed5b52aebf4b` | empreinte `e111ed5b52aebf4b` | **identique** |
| Nuit 1 complète : 1 020 000 messages ingérés + dernières émissions | 52 min 47 s | 2 min 00 s | **×26** |
| Débit d'ingestion (nuit 2) | 457 msg/s | 11 434 msg/s | **×25** |
| CPU total sur les 2 nuits | 13 180 s | 987 s | **×13** |
| Mémoire allouée (pression GC) | 1 430 Go | 142 Go | **×10** |
| Taille des state stores sur disque | 2 641 Mo | 1 685 Mo | −36 % |
| Lignes de code (hors tests) | 967 | 869 | −10 % |
| Variables statiques modifiables | 3 | 0 | |
| `deepCopy` du message par passage | 3 à 5 | 0 (sauf `hash.exclude`) | |

Le batch arrive vers 23 h : avec la version d'origine, une nuit de 1 million de messages met **52 min 47 s** à être absorbée ; avec la version améliorée, **2 min 00 s**.

---

## 2. Aucune régression : comment c'est vérifié

| Garde-fou | Ce qu'il vérifie |
|---|---|
| **Banc nocturne** (`NightlyBatchBenchmarkTest`) : même jeu de données envoyé aux deux versions, sur un vrai broker Kafka embarqué. Chaque message de sortie est intégré dans une empreinte. | À 20 000 clés, les deux versions produisent la **même empreinte** `e111ed5b52aebf4b` et les mêmes comptes (INSERT, UPDATE, DELETE, EXPIRE, tombstones). Contenu, statuts et lignage sont identiques octet par octet. |
| **`CanonicalHashTest`** : contient une copie de l'ancien calcul de hash et le compare au nouveau (accents, emoji, grands nombres, champ absent, ordre des clés). | Les hash déjà en store restent valides : pas de faux UPDATE au déploiement. Ce test a trouvé 2 écarts pendant le développement (emoji, champ absent), corrigés avant le commit. |
| **Tests existants** (`CdcTopologyTest`, `CdcTopologyIT`, tests de propriétés…) | Adaptés à la nouvelle API ; les vérifications métier sont inchangées. |
| **Nouveaux tests unitaires** : `CdcDecisionTest`, `MessageHasherTest`, `StoreSerdeTest`, `FilterValuesAnyMatchTest` | La règle CDC, la partie hashée et le format binaire des stores. |

> À 1 million de clés, l'empreinte d'un run à l'autre n'est pas stable, **pour les deux versions**. Les fenêtres de dédoublonnage (20 s dans le banc) et l'expiration dépendent de l'horloge réelle : selon la vitesse d'ingestion, deux messages d'une même rafale tombent ou non dans la même fenêtre. L'équivalence se vérifie donc à 20 000 clés, où l'ingestion tient dans une fenêtre ; à 1 million, on mesure la performance.

Comportements volontairement conservés, même discutables :

- un DELETE émet `{"cdc":{"status":"DELETE"}}`, puis un tombstone ;
- `databus.flow.name` n'est remplacé que s'il existe déjà dans le message ;
- `event_size` est mesuré au même moment qu'avant, avant l'ajout du champ lui-même ;
- une valeur STASIS met à jour le message stocké (son timestamp sert à l'expiration).

Seul changement de comportement : **un bug corrigé**. Avec `logs.hash.exclude` configuré, l'ancien code supprimait les champs exclus **du message émis**, pas seulement de la partie hashée. La config actuelle (exclude vide) n'est pas concernée.

---

## 3. Le banc de performance

Le batch arrive chaque soir vers 23 h : un script pousse tout le référentiel d'un coup. Le banc reproduit ça.

| Étape | Ce qui se passe |
|---|---|
| **Nuit 1** (1 020 000 messages) | 1 000 000 de clés. 2 % arrivent en rafale (brouillon puis version finale), 1 % sont filtrées (`Server Chassis`), 1 % ont un timestamp de plus de 15 jours (→ EXPIRE). |
| **Veille 60 s** | Aucun message : on mesure le coût des ponctuations à vide. |
| **Nuit 2** (1 020 000 messages) | Même référentiel. 1 % de nouvelles clés, 1 % supprimées (tombstone → DELETE), 3 % modifiées (→ UPDATE), quelques rafales ; le reste est identique (→ STASIS, rien n'est émis). |

Conditions :

- broker Kafka KRaft embarqué, 4 partitions, 4 threads Kafka Streams, RocksDB ;
- config de `application-test.yml`, avec des durées réduites pour tenir dans un test (fenêtre de dédoublonnage 20 min → 20 s, ponctuation 5 min → 5 s, expiration quotidienne → 30 s) ;
- une seule machine (Windows 11, JDK 21, `-Xmx4g`), runs lancés l'un après l'autre.

Mesures : durée et débit d'une phase (jusqu'à ce que le lag d'entrée soit à 0), CPU du process, mémoire allouée par les threads Kafka Streams (indicateur de pression sur le GC), taille des stores sur disque.

Le banc de la version d'origine utilise sa propre fabrique de topologie (l'API a changé) : [benchmark/BenchmarkTopologyFactory-original.java.txt](benchmark/BenchmarkTopologyFactory-original.java.txt). Pour le rejouer, copiez le dossier `src/test/java/.../benchmark` sur `main` et remplacez `BenchmarkTopologyFactory.java` par ce fichier.

Relancer le banc :

```
mvn test -Dsurefire.excludedGroups= -Dgroups=benchmark -Dbench.keys=1000000 -Dbench.label=mon-run
# résultat : target/benchmark/mon-run.md
```

### Résultats détaillés à 1 000 000 de clés

**Version d'origine**

| Phase | Entrées | Durée (s) | Débit (evt/s) | CPU process (s) | Alloué threads streams (Mo) | Sorties |
|---|---:|---:|---:|---:|---:|---|
| nuit 1 - ingestion | 1 020 000 | 2379,5 | 429 | 4779,8 | 463 656 | {INSERT=949672, EXPIRE=9468, TOMBSTONE=9468} |
| nuit 1 - émissions (fin fenêtre) | 0 | 787,2 | - | 1008,8 | 288 862 | {INSERT=41597, EXPIRE=479, TOMBSTONE=479} |
| veille 60 s (ponctuations) | 0 | 60,0 | - | 38,8 | 25 760 | {EXPIRE=1322, TOMBSTONE=1322} |
| nuit 2 - ingestion | 1 020 000 | 2230,7 | 457 | 4943,3 | 386 358 | {INSERT=17154, UPDATE=27595, DELETE=9200, EXPIRE=8990, TOMBSTONE=18190} |
| nuit 2 - émissions (fin fenêtre) | 0 | 768,9 | - | 2409,5 | 299 592 | {INSERT=3763, UPDATE=2405, DELETE=800, EXPIRE=758, TOMBSTONE=1558} |
| **Total** | | | | **13180,1** | **1 464 228** | |

Sorties totales : {INSERT=1012186, UPDATE=30000, DELETE=10000, EXPIRE=22286, TOMBSTONE=32286}

Taille des state stores sur disque (fin) : 2 640,9 Mo

Empreinte de sortie : `534343485e7e51c1`

**Version améliorée**

| Phase | Entrées | Durée (s) | Débit (evt/s) | CPU process (s) | Alloué threads streams (Mo) | Sorties |
|---|---:|---:|---:|---:|---:|---|
| nuit 1 - ingestion | 1 020 000 | 97,2 | 10 494 | 529,1 | 70 941 | {INSERT=772403, EXPIRE=6637, TOMBSTONE=6637} |
| nuit 1 - émissions (fin fenêtre) | 0 | 22,9 | - | 76,8 | 10 651 | {INSERT=217597, EXPIRE=3363, TOMBSTONE=3363} |
| veille 60 s (ponctuations) | 0 | 60,0 | - | 3,5 | 31 | {} |
| nuit 2 - ingestion | 1 020 000 | 89,2 | 11 434 | 375,8 | 64 056 | {INSERT=19900, UPDATE=30000, DELETE=10000, EXPIRE=9373, TOMBSTONE=19373} |
| nuit 2 - émissions (fin fenêtre) | 0 | 20,6 | - | 2,0 | 39 | {EXPIRE=627, TOMBSTONE=627} |
| **Total** | | | | **987,3** | **145 718** | |

Sorties totales : {INSERT=1009900, UPDATE=30000, DELETE=10000, EXPIRE=20000, TOMBSTONE=30000}

Taille des state stores sur disque (fin) : 1 685,4 Mo

Empreinte de sortie : `ad294a2cbf789f44`

Lecture :

- **Veille à vide (60 s)** : l'origine consomme 38,8 s de CPU, la version améliorée 3,5 s. C'est le coût des ponctuations qui parcourent tout le store, payé même quand aucun message n'arrive.
- **Émissions de fin de fenêtre** : l'origine met 13 min pour vider le dédoublonnage, la version améliorée 21 à 23 s.
- **Comptes de sortie** : ils diffèrent légèrement entre les runs à 1M (par exemple INSERT 1 012 186 contre 1 009 900). C'est l'effet du timing décrit plus haut : quand l'ingestion est lente, l'expiration et les fenêtres de 20 s se déclenchent à d'autres moments. Les deux versions sont équivalentes à 20 000 clés.

### Pourquoi c'est plus rapide

Avant le refactoring, un profilage JFR a montré que le temps CPU partait surtout dans la **conversion JSON** (Jackson) :

1. La ponctuation de dédoublonnage parcourait et **décodait tout le store** toutes les 5 minutes : 1er poste de CPU.
2. L'expiration parcourait aussi **tout le store CDC**, en décodant chaque message.
3. Chaque message était décodé depuis le store, copié 3 à 5 fois (`deepCopy`), puis réencodé.
4. Un `store.flush()` après **chaque** message forçait l'écriture RocksDB.

Ce que fait la version améliorée sur ces 4 points :

| Problème | Solution |
|---|---|
| Ponctuations qui parcourent tout le store | **Index trié par échéance** (`TimeIndex`) : un store RocksDB dont la clé commence par la date. La ponctuation lit seulement les entrées échues (`range`). |
| Décodage JSON pour décider INSERT/UPDATE/STASIS | Le store CDC garde `CdcState` = `{timestamp, hash, message en octets}` en **binaire**. La décision compare des hash, sans décoder. |
| Copies du message | Le message est modifié **sur place** : à chaque étape, un seul consommateur l'utilise. |
| Chemins JSON relus à chaque message | Chemins préparés **une fois** au démarrage (`JsonPath`). |
| Hash : arbre canonique → texte → SHA3 | Le JSON trié est écrit **directement** dans le SHA3 (`CanonicalHash`), avec le même résultat. |
| `flush()` après chaque message | Supprimé : Kafka Streams flushe déjà à chaque commit. |
| STASIS réécrit le store même sans changement | Rien n'est écrit si le message est identique octet pour octet. |

---

## 4. Lisibilité et bonnes pratiques

| Critère | Origine | Améliorée |
|---|---|---|
| Lignes de code (hors tests, hors lignes vides et imports) | 967 | 869 |
| Où est la règle CDC ? | Répartie dans 5 classes : `CdcEngine`, `KafkaCdcEventHandler`, `CdcEventHandler`, `KafkaKeyValueStore`, `ChangeDetector` | **`CdcDecision`** : 10 lignes, sans Kafka, testable seule |
| Chemins `/cdc/hash`, `/cdc/status`, `/@timestamp` | Variables **statiques modifiables** dans `CdcMessageBridge`, remplies au démarrage par Spring ; les tests devaient les forcer par réflexion | Objet `CdcPaths` passé explicitement (bean Spring) |
| Réflexion dans les tests unitaires | Oui (statiques de `CdcMessageBridge`) | Non (elle reste seulement dans le banc) |
| Style | Chaînes `Optional` / `Stream` pour des cas simples | `if` / `for` simples |
| Effets de bord cachés | `hash.exclude` modifiait le message émis (bug) | Corrigé, couvert par un test |
| Format des stores | JSON via `JsonSerde` + type générique `DeduplicationState<JsonNode>` | Format binaire documenté (`CdcState`, `PendingState`) avec un test aller-retour |
| Complexité des ponctuations | O(taille du store) à chaque passage | O(nombre d'entrées échues) |

Point honnête : la version améliorée compte **plus de branches visibles** (`if`/`for` : 89 contre 48 au comptage). La complexité n'a pas augmenté : l'ancien code la cachait dans des enchaînements `Optional.map(...).filter(...)`. Les nouvelles classes ajoutent aussi un concept, l'index temporel, qu'il faut comprendre une fois (voir `TimeIndex`).

### Ordre de lecture conseillé

1. `topology/CdcTopology` : le schéma complet du flux.
2. `processor/CdcDecision` : la règle métier.
3. `processor/CdcProcessor` : application de la décision et expiration.
4. `processor/DeduplicationProcessor` : absorption des rafales.
5. `store/TimeIndex` : l'index trié par échéance.
6. `cdc/MessageHasher` et `cdc/CanonicalHash` : le calcul du hash.

---

## 5. Ce qui a changé, classe par classe

| Origine | Améliorée |
|---|---|
| `processor/CdcEngine`, `eventhandler/CdcEventHandler`, `eventhandler/KafkaCdcEventHandler`, `store/CdcStore`, `store/KafkaKeyValueStore` | `processor/CdcProcessor` + `processor/CdcDecision` |
| `cdc/ChangeDetector`, `common/JsonNodeHashing` | `cdc/CanonicalHash` + `cdc/MessageHasher` |
| `cdc/CdcMessageBridge` (statiques) | `cdc/CdcPaths` (record injecté) |
| `common/JsonNodeExtensions` | `json/JsonPath` (chemin préparé une fois) + `json/Json` |
| `common/SizeMetrics` | `Json.serializedSize` |
| `DeduplicationProcessor.DeduplicationState` (JSON) | `store/PendingState` (binaire) |
| store CDC en JSON | `store/CdcState` (binaire) |
| — | `store/TimeIndex` (index par échéance), `store/BinarySerde` |
| `Keep`, `FilterValuesAnyMatch`, `DatabusMetadata`, `SetDatabusEventLineage`, `CdcTopology` | Même rôle, réécrits sans copies ni chemins relus |

---

## 6. Déploiement : à savoir

1. **Le format des stores change.** Les anciens stores (JSON) ne sont pas lisibles par la nouvelle version. Il faut démarrer avec un état vide :
   - soit un **nouvel `application.id`** : nouveaux stores et changelogs, les anciens topics peuvent être supprimés ensuite ;
   - soit un reset : `kafka-streams-application-reset` + suppression du state dir local.
2. **Conséquence fonctionnelle** : au premier batch après déploiement, toutes les clés sont inconnues et repartent en **INSERT**. Les consommateurs en aval doivent le tolérer, ou il faut prévoir le déploiement avant un batch où c'est acceptable.
3. **Deux topics changelog de plus** : `<cdc-store>-expiry-index` et `<deduplication-store>-emit-index`. Ils sont petits (clé = date + clé métier, valeur vide).
4. Le hash est **identique** à l'ancien : si un état est reconstruit à partir d'anciennes sorties, les hash restent comparables.
5. Configuration : **inchangée** (mêmes propriétés, mêmes valeurs).
