# Preuves d'exécution sur Onyxia (2026-12-01, 17:12 à 17:18 UTC)

L'exécution a lieu dans le service `vscode-pyspark-894085`, namespace et bucket `user-r-queriaux-ece`, commit `f5cd2ea`. Les captures de terminal montrent toutes l'en-tête de `run_pipeline.sh` (date UTC et heure de Paris, hôte, namespace, bucket). La capture 06 fait exception : son en-tête sort du cadre, mais le namespace et la date restent visibles dans le listing S3 en bas.

Les pages S3 de l'interface Onyxia affichent l'identifiant (`user-r-queriaux-ece` dans le fil d'Ariane) et une heure relative (« Today at 6:12 PM », heure de Paris). La date complète de ces mêmes objets figure dans la capture 10 (`2026-12-01 17:12:54` UTC, etc.).

| Fichier | Contenu |
| --- | --- |
| `01_onyxia_service.png` | Page *My Services* : service `vscode-pyspark` en cours, `helm list --namespace user-r-queriaux-ece`, quota CPU 3/4 |
| `02_ingest_job.png` | Étape `ingest` : quota, création ConfigMap/Secret, Job `openflights-ingest` *Complete* (39 s), pod *Completed* sur `compute-01`, SHA-256 OK, fichiers raw sur S3 |
| `03_s3_raw.png` | Explorateur S3 : `project/openflights/raw/ingest_date=2026-12-01/` (6 objets) |
| `04_silver_spark.png` | Étape `silver` : Spark 4.1.1, rapport qualité (66 770 routes valides, 893 rejetées), listing S3 silver |
| `05_s3_silver.png`, `05b_s3_silver_routes.png` | Explorateur S3 : `silver/` (tables et `_rejected/`, `_quality/`) puis `silver/routes/` |
| `06_gold_duckdb.png` | Étape `gold` : DuckDB 1.5.6, classements des hubs, concordance de Spearman, pays, compagnies, listing S3 gold |
| `07_s3_gold.png` | Explorateur S3 : `gold/` (3 tables × Parquet et CSV) |
| `08_verify.png` | Étape `verify` : 11/11 PASS |
| `09_bench.png` | Étape `bench` : mesures Spark, DuckDB et Python sur Onyxia |
| `10_kubectl.png` | Étape `evidence` : contenu et taille de chaque couche S3, `kubectl get jobs,pods` |
| `11_spark_ui.png` | Complément : interface web de Spark pendant `bench_spark.py` (application `openflights-bench`, 2026/12/01 17:16) |
| `12_s3_project.png` | Explorateur S3 : `project/openflights/` (raw, silver, gold, verification, bench, logs) |

Le dossier `logs/` contient les traces texte complètes de cette exécution, rapatriées depuis `s3://user-r-queriaux-ece/project/openflights/logs/` : `01_ingest.log` à `06_evidence.log`, `quality_report.json`, `verification_report.json`, `bench.md` et les fichiers JSON des mesures.
