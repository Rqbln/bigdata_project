Mesures du 2026-12-01 17:17 UTC, hôte vscode-pyspark-894085-0, médiane de 5 exécutions (3 pour x100). Requête : routes et destinations distinctes par aéroport, top 10.

| Mesure | Spark (local[*], 3 cœurs) | DuckDB | Python stdlib |
| --- | ---: | ---: | ---: |
| Démarrage du moteur (s) | 6.92 | 0.111 | 0 |
| Requête sur routes.dat CSV, S3 (s) | 1.157 | 0.49 | 0.229 (fichier local) |
| Requête sur le même contenu en Parquet, S3 (s) | 1.088 | 0.263 | - |
| Requête silver x1 : 66,770 lignes, 0.4 Mo Parquet (s) | 0.935 | 0.256 | - |
| Requête silver x10 : 667,700 lignes, 3.8 Mo Parquet (s) | 1.293 | 0.394 | - |
| Requête silver x100 : 6,677,000 lignes, 44.2 Mo Parquet (s) | 5.692 | 1.173 | - |

Taille routes.dat : CSV 2.38 Mo, Parquet 0.50 Mo (21 % du CSV).
