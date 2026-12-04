# kstream-compact : fonctionnement, améliorations et refonte

Ce document explique ce que fait le service, détaille les améliorations possibles sur le code actuel, puis décrit l'architecture qu'on adopterait en repartant de zéro.

> Les gains de performance indiqués ci-dessous sont des estimations issues de la lecture du code. Ils n'ont pas été mesurés.

---

## 1. Ce que fait le projet

Le service lit des messages JSON sur un topic Kafka. Pour chaque objet métier, identifié par sa clé, il ne publie que **les vrais changements d'état** (`INSERT`, `UPDATE`, `DELETE`, `EXPIRE`). Il supprime les doublons et les republications identiques.

Ce n'est pas un CDC basé sur les logs d'une base : c'est un **diff de snapshots**. La source envoie des états complets, et le service en déduit ce qui a changé.

Exemple : une source republie toutes les 10 minutes l'état de 1 million de clients. Seuls les quelques centaines de clients qui ont réellement changé sortent du service.

### 1.1 Pipeline

Le pipeline est défini dans `topology/CdcTopology.java` :

```
topic input (clé String, valeur JSON)
   ├─1─ filter      FilterValuesAnyMatch    rejette les messages exclus par configuration
   ├─2─ mapValues   Keep                    ne garde que les champs utiles (liste blanche)
   ├─3─ selectKey   KeyFormatterComposer    normalise la clé (ex: toLowerCase)
   ├─4─ process     DeduplicationProcessor  absorbe les rafales (store "deduplication-store")
   ├─5─ mapValues   JsonNodeHashing         calcule un hash du contenu et l'écrit dans le JSON
   ├─6─ process     CdcProcessor/CdcEngine  compare avec l'état connu (store "cdc-store")
   ├─7─ mapValues   SetDatabusEventLineage  ajoute un "stage" de traçabilité
   ├─8─ mapValues   DatabusMetadata.setFlowName
topic output
```

Les étapes 4 et 6 conservent un état, dans des state stores RocksDB sauvegardés par des changelogs Kafka. Toutes les autres traitent chaque message indépendamment.

### 1.2 Les classes clés

**`FilterValuesAnyMatch`** : malgré son nom, c'est un filtre **d'exclusion** (`noneMatch`). Un message est rejeté dès qu'un champ configuré dans `filter.any-match` a la valeur indiquée. Un message `null` (tombstone) passe toujours.

**`Keep`** : construit un nouveau JSON qui ne contient que les chemins listés dans `keep.fields` (JSON Pointer). C'est ce qui empêche les champs « bruit » (par exemple `lastLogin`) de provoquer de faux `UPDATE`. Il faut garder `/databus`, sinon la lignée repart de 1.

**`KeyFormatterComposer` / `KeyFormatterMapper` / `KeyFormatter`** : chaîne de fonctions appliquées à la clé, déclarée dans `key-formatters`. Chaque fonction est un bean `KeyFormatter` (par exemple `ToLowerCase`).

**`DeduplicationProcessor`** : pour chaque clé, le store garde un `DeduplicationState {pendingValue, nextEmitAt, pendingTombstone}`.
- À la réception d'un message :
  - première valeur pour la clé : elle est mise en attente, avec `nextEmitAt = maintenant + emitInterval` ;
  - valeurs suivantes : elles remplacent la valeur en attente, sans changer `nextEmitAt` (la fenêtre est fixe) ;
  - valeur `null` : un tombstone est mis en attente.
- Une ponctuation toutes les `punctuation-interval` parcourt **tout le store**. Elle émet chaque élément dont l'échéance est passée, puis le supprime du store.

**`JsonNodeHashing` + `ChangeDetector`** : prend le sous-ensemble défini par `include` et `exclude`, le met en forme canonique (clés triées récursivement), calcule un SHA3-256 en hexadécimal et l'écrit dans le message au chemin `logs.paths.hash`.

**`CdcProcessor` / `CdcEngine` / `KafkaCdcEventHandler`** : le cœur du service. Pour chaque message, `CdcEngine.handleEvent` décide de l'événement :

```
value == null ?
 ├─ oui ─ clé inconnue  → rien
 │        sinon         → delete, émet DELETE puis un tombstone
 └─ non ─ clé inconnue  → INSERT
          hash différent → UPDATE
          sinon          → STASIS (la valeur est réécrite dans le store, rien n'est émis)
```

L'expiration est gérée par une ponctuation toutes les `processors.expiration.punctuation-interval`. Elle parcourt tout le cdc-store et lit le timestamp de chaque entrée (`logs.paths.timestamp`). Si ce timestamp est plus ancien que `retention`, elle émet `EXPIRE` puis un tombstone, et supprime l'entrée.

`CdcMetricsReporter` compte les événements par type et logge ces compteurs à chaque ponctuation d'expiration.

**`SetDatabusEventLineage` / `DatabusMetadata`** : ajoutent `databus.event.lineage.stageN` avec `timestamp`, `host`, `pipeline_id`, `processing_duration_ms` (temps écoulé depuis le stage précédent) et `event_size`. `setFlowName` ne remplace le nom du flow que s'il existe déjà.

**`CdcMessageBridge`** : contient les chemins hash, status et timestamp, recopiés dans des variables **statiques** par `@PostConstruct`.

### 1.3 Scénario concret

Configuration : `keep.fields: [/id,/name,/email,/updatedAt,/databus]`, `hash.exclude: [/databus,/updatedAt]`, `retention: 7d`.

| # | Message reçu (clé `USER-A1`) | Résultat |
|---|---|---|
| 1 | `{id:A1,name:Alice,email:a@x.fr,lastLogin:…}` | `lastLogin` est retiré, la clé devient `user-a1` : **INSERT** |
| 2 | Le même message 3 s plus tard | Absorbé par la déduplication |
| 3 | Le même contenu 1 h plus tard, seul `lastLogin` a changé | Même hash : **STASIS**, rien n'est émis |
| 4 | `email` modifié | **UPDATE** |
| 5 | `type: TEST` (exclu par le filtre) | Rejeté |
| 6 | Tombstone | **DELETE** puis tombstone |
| 7 | Une autre clé, sans activité depuis 7 jours | **EXPIRE** puis tombstone |

---

## 2. Améliorer le code actuel

### Phase 0 : sécuriser avant de modifier
- Écrire des tests `TopologyTestDriver` pour chaque scénario du tableau ci-dessus.
- Mettre en place un benchmark JMH du traitement d'un message, et un test de charge avec 1 million de clés pour mesurer la durée des ponctuations.
- Exposer des métriques Micrometer : événements par type, durée des ponctuations, taille des stores.

### Phase 1 : correction et robustesse

| Problème | Risque | Correction |
|---|---|---|
| `selectKey` suivi de `process()` sans repartition | Une même clé formatée peut se retrouver dans deux partitions, donc deux stores, ce qui produit de faux INSERT | Ajouter un `.repartition()` explicite |
| Chemins stockés en `static` mutable, remplis par `@PostConstruct` | Dépendance à l'ordre d'initialisation, code difficile à tester | Injecter un objet `CdcPaths` immuable |
| En STASIS, la valeur est réécrite dans le store | Un objet republié n'expire jamais, et chaque STASIS coûte des écritures inutiles | Décision métier, puis ne plus écrire |
| Un hash absent vaut `null`, et `null == null` | Si la configuration est fausse, tout passe en STASIS sans alerte | Rendre le hash obligatoire et l'alerter |
| `hasChanges(value, stored)` reçoit les arguments dans l'ordre inverse de sa signature | Piège pour une évolution future | Remettre les arguments dans l'ordre |
| `FilterValuesAnyMatch` fait une exclusion | Configuration mal comprise | Renommer la classe |

### Phase 2 : performance (par impact estimé)
1. **Supprimer `store.flush()` à chaque message** dans `CdcEngine`. Kafka Streams flushe déjà au commit.
2. **Ne plus parcourir tout le store** dans les ponctuations de déduplication et d'expiration. Maintenir un index temporel (`emitAt|key`, `expireAt|key`) et le lire avec `range(…, now)`. Le coût passe d'O(nombre de clés) à O(nombre d'entrées échues).
3. **Ne stocker que `{hash, expireAt}`** dans le cdc-store au lieu du JSON complet. Le store, le changelog et le temps de restauration diminuent fortement.
4. **Hash** :
   - réutiliser le `MessageDigest` au lieu de le recréer à chaque message ;
   - remplacer `String.format` par `HexFormat` ;
   - utiliser xxHash ou Murmur3, un hash cryptographique n'étant pas nécessaire ici ;
   - calculer le hash en streaming, sans copie canonique ni `toString`.
5. **Supprimer les `deepCopy` en cascade** (`updateHash`, `updateStatus`, `DatabusMetadata.set`, `setFlowName`). Enrichir le JSON une seule fois en sortie.
6. **Construire à l'avance** :
   - la chaîne de key formatters, aujourd'hui recréée à chaque message ;
   - les `JsonPointer`, à précompiler au démarrage.
7. **Éviter `event_size` calculé par `buffer.toString()`** sur chaque message.
8. **Serdes et réglages** :
   - un serde dédié pour `DeduplicationState` ;
   - un seul `ObjectMapper`, partagé ;
   - `num.stream.threads`, `statestore.cache.max.bytes`, `commit.interval.ms` ;
   - un `RocksDBConfigSetter`, des standby replicas, la compression côté producteur.

### Phase 3 : refactoring
- Un modèle interne `CdcEnvelope(key, payload, hash, timestamp)` : le JSON n'est lu qu'en entrée et écrit qu'en sortie.
- Une fonction pure `decide(stored, incoming) → ChangeEventType`, séparée des effets (écriture dans le store, émission).
- `CdcEventHandler` réduit à une seule méthode `emit(type, key, value)`.
- Moins de `Stream`/`Optional` utilisés sur un seul élément.
- Factoriser `JsonNodeExtensions`.
- Supprimer le code mort : `SizeMetrics`, `isEmpty`, `size`, `sizeInBytes`, `clear` non utilisés.
- Valider la configuration au démarrage, par exemple vérifier que `/databus` est bien dans `keep.fields`.

---

## 3. Si on repartait de zéro

### 3.1 Vérifier d'abord la source
- **Si la source est une base de données qu'on maîtrise** : un vrai CDC log-based avec **Debezium** (Kafka Connect). La base fournit elle-même les INSERT, UPDATE et DELETE. Il n'y a plus de déduplication ni de store de comparaison. Il reste un traitement sans état : filtre, sélection des champs (`Keep`), clé, lignée.
- **Si la source est externe et republie des snapshots** : le diff reste nécessaire, et Kafka Streams reste un bon choix.

### 3.2 Alternatives écartées
| Option | Pourquoi l'écarter |
|---|---|
| Compaction du topic seule | Ne détecte ni les valeurs identiques, ni le type de changement |
| ksqlDB | Trop limité pour la logique de hash, d'expiration et d'émission conditionnelle |
| Flink | Pertinent (TTL d'état, timers par clé), mais c'est une infrastructure de plus à exploiter |
| Consumer + Redis ou Postgres | Perd l'exactly-once et la localité des données, et ajoute un aller-retour réseau par message |

### 3.3 Architecture cible avec Kafka Streams
```
input ─► filtre/Keep ─► formatage clé ─► repartition ─► CdcProcessor ─► enrichissement ─► output
                                                         │
                                       store principal : key → {hash, expireAt}
                                       index temporel  : expireAt|key (+ emitAt|key si dédup)
```
- **Un seul processeur et un seul store principal**, qui ne contient que le hash. Les republications identiques sont arrêtées sans écriture ni buffer.
- **Déduplication temporelle seulement si le métier l'exige.** Elle peut aussi être remplacée par le cache de Kafka Streams.
- **Expiration par index temporel**, sans parcours complet du store.
- **Repartition explicite** après le formatage de la clé.
- **Décision pure** `decide(state, envelope)`, testable sans Kafka.
- **Hash rapide en streaming** (xxHash), et JSON enrichi une seule fois en sortie.
- **Métriques Micrometer dès le départ.**

Résultat attendu : le même service, avec environ deux fois moins de code. Les plus gros gains de performance viendraient du store réduit au hash et des index temporels.
