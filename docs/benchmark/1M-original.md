# Benchmark 1M-original (1 000 000 clés)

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
