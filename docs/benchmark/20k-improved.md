# Benchmark 20k-improved (20 000 clés)

| Phase | Entrées | Durée (s) | Débit (evt/s) | CPU process (s) | Alloué threads streams (Mo) | Sorties |
|---|---:|---:|---:|---:|---:|---|
| nuit 1 - ingestion | 20 400 | 29,9 | 683 | 31,3 | 1 738 | {INSERT=19800, EXPIRE=131, TOMBSTONE=130} |
| nuit 1 - émissions (fin fenêtre) | 0 | 0,2 | - | 2,5 | 16 | {EXPIRE=65, TOMBSTONE=65} |
| veille 60 s (ponctuations) | 0 | 60,0 | - | 2,5 | 31 | {} |
| nuit 2 - ingestion | 20 400 | 2,1 | 9 901 | 10,3 | 598 | {} |
| nuit 2 - émissions (fin fenêtre) | 0 | 30,1 | - | 7,8 | 722 | {INSERT=398, UPDATE=600, DELETE=200, EXPIRE=200, TOMBSTONE=400} |
| **Total** | | | | **54,3** | **3 105** | |

Sorties totales : {INSERT=20198, UPDATE=600, DELETE=200, EXPIRE=400, TOMBSTONE=600}

Taille des state stores sur disque (fin) : 56,4 Mo

Empreinte de sortie : `e111ed5b52aebf4b`
