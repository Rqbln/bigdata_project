# Preuves d'exécution sur Onyxia

Chaque capture doit montrer l'identifiant Onyxia (`user-r-queriaux-ece`), ainsi que la date et l'heure : soit l'en-tête imprimé par `run_pipeline.sh`, soit l'horloge du système visible dans la capture.

| Fichier | Contenu |
| --- | --- |
| `01_onyxia_service.png` | Page *Mes services* d'Onyxia : service `vscode-pyspark` en cours d'exécution, identifiant visible |
| `02_ingest_job.png` | Terminal, étape `ingest` : `kubectl get job/pods`, logs du Job (SHA-256 OK), `aws s3 ls` de la partition raw |
| `03_s3_raw.png` | Explorateur S3 d'Onyxia : `project/openflights/raw/ingest_date=…/` (6 fichiers) |
| `04_silver_spark.png` | Terminal, étape `silver` : version de Spark, rapport qualité, `aws s3 ls` de silver |
| `05_s3_silver.png` | Explorateur S3 : `project/openflights/silver/` (tables et `_rejected/`) |
| `06_gold_duckdb.png` | Terminal, étape `gold` : top 10 des hubs et corrélation des classements |
| `07_s3_gold.png` | Explorateur S3 : `project/openflights/gold/` (3 tables × Parquet et CSV) |
| `08_verify.png` | Terminal, étape `verify` : 11/11 PASS |
| `09_bench.png` | Terminal, étape `bench` : tableau comparatif |
| `10_kubectl.png` | Terminal, étape `evidence` : `kubectl get jobs,pods` et résumé des tailles par couche |

Le dossier `logs/` contient les traces texte complètes de l'exécution sur Onyxia (`01_ingest.log` à `06_evidence.log`, `quality_report.json`, `verification_report.json`, `bench.md`). Elles sont aussi copiées dans `s3://user-r-queriaux-ece/project/openflights/logs/`.
