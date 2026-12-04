# Benchmark 20k-original (20 000 clés)

| Phase | Entrées | Durée (s) | Débit (evt/s) | CPU process (s) | Alloué threads streams (Mo) | Sorties |
|---|---:|---:|---:|---:|---:|---|
| nuit 1 - ingestion | 20 400 | 59,6 | 342 | 97,3 | 6 096 | {INSERT=19800, EXPIRE=147, TOMBSTONE=147} |
| nuit 1 - émissions (fin fenêtre) | 0 | 0,2 | - | 2,2 | 381 | {EXPIRE=53, TOMBSTONE=53} |
| veille 60 s (ponctuations) | 0 | 60,0 | - | 7,5 | 608 | {} |
| nuit 2 - ingestion | 20 400 | 54,9 | 372 | 85,9 | 5 757 | {INSERT=396, UPDATE=596, DELETE=198, EXPIRE=57, TOMBSTONE=255} |
| nuit 2 - émissions (fin fenêtre) | 0 | 1,0 | - | 3,4 | 548 | {INSERT=2, UPDATE=4, DELETE=2, EXPIRE=143, TOMBSTONE=145} |
| **Total** | | | | **196,3** | **13 390** | |

Sorties totales : {INSERT=20198, UPDATE=600, DELETE=200, EXPIRE=400, TOMBSTONE=600}

Taille des state stores sur disque (fin) : 55,8 Mo

Empreinte de sortie : `e111ed5b52aebf4b`
