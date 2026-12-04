package com.hbo.compact.cdc;

import com.hbo.compact.json.JsonPath;
import com.hbo.compact.property.LogsProperties;

/**
 * Chemins où le service lit ou écrit ses métadonnées dans le message (logs.paths).
 *
 * <p>Remplace les variables statiques mutables de l'ancien CdcMessageBridge : l'objet est
 * immuable et injecté là où il sert.
 */
public record CdcPaths(JsonPath hash, JsonPath status, JsonPath timestamp) {

  public static CdcPaths from(LogsProperties.Paths paths) {
    return new CdcPaths(
        JsonPath.of(paths.getHash()),
        JsonPath.of(paths.getStatus()),
        JsonPath.of(paths.getTimestamp()));
  }
}
