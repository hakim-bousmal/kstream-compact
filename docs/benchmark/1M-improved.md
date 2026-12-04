# Benchmark 1M-improved (1 000 000 clés)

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
