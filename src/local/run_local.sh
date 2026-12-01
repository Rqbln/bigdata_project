#!/usr/bin/env bash
# Répétition locale du pipeline, avant exécution sur Onyxia (développement uniquement).
# Prérequis : un S3 compatible sur localhost:8333 (SeaweedFS dans le réseau Docker "bigdata-lab"),
# un cluster Kubernetes local (minikube) comme contexte kubectl courant, Docker, uv.
# Usage : bash src/local/run_local.sh [étapes...]
set -euo pipefail
cd "$(dirname "$0")/../.."

export KUBERNETES_NAMESPACE="${KUBERNETES_NAMESPACE:-user-r-queriaux-ece}"
export AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-local-access-key}"
export AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-local-secret-key}"
export AWS_SESSION_TOKEN=""
export AWS_DEFAULT_REGION=us-east-1
export S3_ENDPOINT_URL=http://localhost:8333
export JOB_S3_ENDPOINT_URL=http://host.minikube.internal:8333   # vu depuis un pod minikube
unset AWS_PROFILE AWS_CONFIG_FILE AWS_SHARED_CREDENTIALS_FILE

aws --endpoint-url "$S3_ENDPOINT_URL" s3api head-bucket --bucket "$KUBERNETES_NAMESPACE" 2>/dev/null \
  || aws --endpoint-url "$S3_ENDPOINT_URL" s3api create-bucket --bucket "$KUBERNETES_NAMESPACE"

# Conteneur Spark (même version majeure que le service vscode-pyspark d'Onyxia), dépôt monté sur /work
if ! docker ps --format '{{.Names}}' | grep -qx spark-openflights; then
  docker rm -f spark-openflights >/dev/null 2>&1 || true
  docker run -d --name spark-openflights --network bigdata-lab -u root -e HOME=/root \
    -v "$PWD":/work -v spark-ivy:/root/.ivy2.5.2 -w /work apache/spark:4.1.3-python3 sleep infinity >/dev/null
fi
# hadoop-aws n'est pas fourni par l'image apache/spark (il l'est dans l'image Onyxia)
export SPARK_SUBMIT='docker exec -e INGEST_DATE=$INGEST_DATE -e LAB_BUCKET_NAME=$LAB_BUCKET_NAME
  -e PROJECT_PREFIX=$PROJECT_PREFIX -e OUT_DIR=$OUT_DIR -e S3_ENDPOINT_URL=http://seaweedfs:8333
  -e AWS_ACCESS_KEY_ID=$AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY=$AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN=
  -e KUBERNETES_NAMESPACE=$KUBERNETES_NAMESPACE spark-openflights /opt/spark/bin/spark-submit
  --packages org.apache.hadoop:hadoop-aws:3.4.2'
export SPARK_SUBMIT="${SPARK_SUBMIT//$'\n'/ }"

exec bash src/run_pipeline.sh "$@"
