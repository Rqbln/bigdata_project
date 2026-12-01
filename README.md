# Hubs du réseau aérien mondial : pipeline OpenFlights sur Onyxia

**Auteur** : QUERIAUX Robin (groupe 31, projet réalisé seul)

**Prérequis** : un service `vscode-pyspark` d'Onyxia (Spark 4.1, `kubectl`, `aws` CLI ≥ 2.13, `uv`, Python 3) avec le bucket personnel S3 (`$KUBERNETES_NAMESPACE`). Le service doit avoir accès à Internet (GitHub et PyPI). Le quota `onyxia-quota` doit laisser 500m CPU et 256Mi libres pour le Job d'ingestion. Aucun identifiant n'est versionné : le jeton STS du service est transmis au Job par un Secret éphémère.

**Jeu de données** : [OpenFlights](https://openflights.org/data.php) : `airports.dat`, `airlines.dat`, `routes.dat` et `countries.dat`, téléchargés depuis [jpatokal/openflights@ca55d41](https://github.com/jpatokal/openflights/tree/ca55d419b8897f9e12891a9cc0ab4bc45c8b7346/data). Licence : Open Database License 1.0, contenus sous Database Contents License 1.0. Téléchargé le 2026-12-01. Taille brute : **3 907 258 octets (3,9 Mo)**, empreintes SHA-256 dans [`src/ingest/ingest_raw.sh`](src/ingest/ingest_raw.sh). Les routes datent de juin 2014 (dernière mise à jour de la source).

**Problématique** : quels aéroports structuraient le réseau aérien mondial en juin 2014, et leur classement change-t-il selon la mesure retenue (routes au départ, destinations distinctes, pays étrangers desservis) ? Pour chaque pays, quelle part des routes au départ est internationale ? Chaque indicateur des tables gold est recalculé par un programme indépendant, puis comparé.

**Chemins S3** (bucket `user-r-queriaux-ece`, préfixe `project/openflights/`) :

| Couche | Chemin | Format |
| --- | --- | --- |
| Raw | `raw/ingest_date=AAAA-MM-JJ/{airports,airlines,routes,countries}.dat`, `_SOURCE.json`, `_MANIFEST.sha256` | CSV d'origine, non modifié |
| Silver | `silver/{airports,airlines,countries,routes}/`, `silver/_rejected/{airports,airlines,routes}/`, `silver/_quality/quality_report.json` | Parquet (Spark) |
| Gold | `gold/{airport_hubs,country_connectivity,airline_network}.{parquet,csv}` | Parquet + CSV (DuckDB) |
| Contrôles | `verification/verification_report.json`, `bench/`, `logs/` | JSON, Parquet, texte |

**Reproduction** (terminal du service VS Code, environ 3 minutes) :

```bash
cd ~/work && git clone https://github.com/Rqbln/bigdata_project.git && cd bigdata_project
bash src/run_pipeline.sh            # ingest -> silver -> gold -> verify -> bench -> evidence
```

| Étape | Composant | Ce qu'elle fait | Journal |
| --- | --- | --- | --- |
| `ingest` | Job Kubernetes [`k8s/job-ingest-raw.yaml`](k8s/job-ingest-raw.yaml) | Télécharge la source à un commit figé, vérifie les SHA-256, dépose dans raw | `evidence/logs/01_ingest.log` |
| `silver` | Spark [`src/spark/silver.py`](src/spark/silver.py) | Type les données, isole les rejets avec leur motif, normalise les pays, calcule les distances | `02_silver.log` |
| `gold` | DuckDB [`src/gold/sql/*.sql`](src/gold/sql) | Construit les tables hubs, pays et compagnies | `03_gold.log` |
| `verify` | Python stdlib [`src/verify/`](src/verify/verify_independent.py) | Recalcule les indicateurs depuis raw et les compare au gold (11 contrôles) | `04_verify.log` |
| `bench` | Spark, DuckDB, Python | Compare CSV et Parquet, les trois moteurs, et les volumes x1, x10, x100 | `05_bench.log`, `bench.md` |
| `evidence` | `aws s3 ls`, `kubectl` | Liste le contenu du bucket et les pods | `06_evidence.log` |

**Reprise** : chaque étape écrase sa sortie, on peut donc relancer n'importe quelle étape seule, par exemple `bash src/run_pipeline.sh silver gold verify`. Sans `INGEST_DATE`, la reprise utilise la dernière partition raw présente sur S3. `INGEST_DATE=2026-12-01 bash src/run_pipeline.sh gold` cible une partition précise. Si le Job échoue (quota, réseau), le même script d'ingestion est relancé automatiquement depuis le service. Si le jeton S3 a expiré (`ExpiredToken`), il faut redémarrer le service Onyxia ou recharger les identifiants depuis *Mon compte*. Pour faire le ménage : `aws s3 rm --recursive s3://$KUBERNETES_NAMESPACE/project/openflights/bench/`, puis `kubectl delete job openflights-ingest`.

**Répétition locale** (développement) : `bash src/local/run_local.sh` rejoue le même pipeline sur SeaweedFS (Docker), minikube et un conteneur `apache/spark:4.1.3`.
