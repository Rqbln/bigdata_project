#!/usr/bin/env bash
# Orchestration du pipeline OpenFlights sur Onyxia (service vscode-pyspark), depuis la racine du dépôt.
#
#   bash src/run_pipeline.sh                      # toutes les étapes
#   bash src/run_pipeline.sh silver gold verify   # reprise à partir d'une étape (idempotent)
#   INGEST_DATE=2026-12-01 bash src/run_pipeline.sh gold   # cibler une partition raw précise
#
# Étapes : ingest silver gold verify bench evidence. Chaque étape écrit evidence/logs/NN_<étape>.log.
set -uo pipefail
cd "$(dirname "$0")/.." || exit 1

export LAB_BUCKET_NAME="${LAB_BUCKET_NAME:-$KUBERNETES_NAMESPACE}"
export PROJECT_PREFIX="${PROJECT_PREFIX:-project/openflights}"
export S3_ENDPOINT_URL="${S3_ENDPOINT_URL:-https://$AWS_S3_ENDPOINT}"
export AWS_ENDPOINT_URL="$S3_ENDPOINT_URL"        # aws cli >= 2.13
export AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-east-1}"
export OUT_DIR="evidence/logs"
unset VIRTUAL_ENV                                  # uv utilise le .venv du projet
SPARK_SUBMIT="${SPARK_SUBMIT:-spark-submit}"       # surchargé par src/local/run_local.sh
JOB_S3_ENDPOINT_URL="${JOB_S3_ENDPOINT_URL:-$S3_ENDPOINT_URL}"
BASE="s3://$LAB_BUCKET_NAME/$PROJECT_PREFIX"
WORK=".cache"
mkdir -p "$OUT_DIR" "$WORK"

if [ -z "${INGEST_DATE:-}" ]; then
  if [[ " ${*:-all} " == *" ingest "* || " ${*:-all} " == *" all "* ]]; then
    INGEST_DATE=$(date -u +%F)
  else  # reprise : dernière partition raw présente sur S3
    INGEST_DATE=$(aws s3 ls "$BASE/raw/" | sed -n 's/.*ingest_date=\([0-9-]*\)\/.*/\1/p' | sort | tail -1)
  fi
fi
export INGEST_DATE
RAW="$BASE/raw/ingest_date=$INGEST_DATE"

header() {
  echo "=================================================================="
  echo "Étape      : $1"
  echo "Date       : $(date -u '+%Y-%m-%d %H:%M:%S UTC') ($(TZ=Europe/Paris date '+%H:%M:%S heure de Paris'))"
  echo "Hôte       : $(hostname) | namespace : ${KUBERNETES_NAMESPACE:-?} | utilisateur : $(whoami)"
  echo "Bucket     : $LAB_BUCKET_NAME | endpoint : $S3_ENDPOINT_URL"
  echo "Partition  : ingest_date=$INGEST_DATE | commit : $(git rev-parse --short HEAD 2>/dev/null || echo n/a)"
  echo "=================================================================="
}
r() { echo; echo "\$ $*"; eval "$@"; local rc=$?; [ $rc -ne 0 ] && echo "[exit code $rc]"; return $rc; }

# ------------------------------------------------------------------ 1. ingestion (Job Kubernetes)
step_ingest() {
  r 'kubectl get resourcequota'
  kubectl delete job openflights-ingest --ignore-not-found --wait=true
  kubectl delete configmap ingest-config ingest-script --ignore-not-found
  kubectl delete secret s3-credentials --ignore-not-found
  r 'kubectl create configmap ingest-script --from-file=src/ingest/ingest_raw.sh'
  r "kubectl create configmap ingest-config --from-literal=LAB_BUCKET_NAME=$LAB_BUCKET_NAME \
      --from-literal=INGEST_DATE=$INGEST_DATE --from-literal=PROJECT_PREFIX=$PROJECT_PREFIX \
      --from-literal=AWS_ENDPOINT_URL=$JOB_S3_ENDPOINT_URL --from-literal=AWS_DEFAULT_REGION=$AWS_DEFAULT_REGION"
  # Jeton STS d'Onyxia passé au Job par un Secret éphémère (jamais écrit dans le dépôt)
  local envfile; envfile=$(mktemp)
  { echo "AWS_ACCESS_KEY_ID=$AWS_ACCESS_KEY_ID"; echo "AWS_SECRET_ACCESS_KEY=$AWS_SECRET_ACCESS_KEY"
    [ -n "${AWS_SESSION_TOKEN:-}" ] && echo "AWS_SESSION_TOKEN=$AWS_SESSION_TOKEN"; } > "$envfile"
  echo; echo "\$ kubectl create secret generic s3-credentials --from-env-file=<fichier temporaire>"
  kubectl create secret generic s3-credentials --from-env-file="$envfile"; rm -f "$envfile"
  r 'kubectl apply -f k8s/job-ingest-raw.yaml'

  local status=""
  for _ in $(seq 1 75); do
    status=$(kubectl get job openflights-ingest -o jsonpath='{.status.succeeded}/{.status.failed}')
    [[ "$status" == 1/* ]] && break
    [[ "$status" == */3 ]] && break
    sleep 4
  done
  r 'kubectl get job openflights-ingest -o wide'
  r 'kubectl get pods -l app.kubernetes.io/component=ingest-raw -o wide'
  r 'kubectl logs job/openflights-ingest --tail=50'
  kubectl delete secret s3-credentials --ignore-not-found
  kubectl delete configmap ingest-config ingest-script --ignore-not-found
  if [[ "$status" != 1/* ]]; then
    echo; echo "!! Le Job n'a pas abouti (statut succeeded/failed = '$status')."
    r 'kubectl describe job openflights-ingest | tail -20'
    echo "!! Repli : même script exécuté depuis le service VS Code."
    r 'WORK_DIR=$WORK/ingest sh src/ingest/ingest_raw.sh' || return 1
  fi
  r "aws s3 ls $RAW/"
}

# ------------------------------------------------------------------ 2. raw -> silver (Spark)
step_silver() {
  r "$SPARK_SUBMIT --master 'local[*]' --driver-memory 1g src/spark/silver.py 2> $WORK/silver.stderr.log" || {
    tail -40 "$WORK/silver.stderr.log"; return 1; }
  r "aws s3 cp --only-show-errors $OUT_DIR/quality_report.json $BASE/silver/_quality/quality_report.json"
  r "aws s3 ls --recursive --human-readable $BASE/silver/"
}

# ------------------------------------------------------------------ 3. silver -> gold (DuckDB)
step_gold() {
  r 'uv run --frozen python src/gold/gold.py' || return 1
  r "aws s3 ls --human-readable $BASE/gold/"
}

# ------------------------------------------------------------------ 4. vérification indépendante
step_verify() {
  rm -rf "$WORK/verify" && mkdir -p "$WORK/verify/raw" "$WORK/verify/gold"
  r "aws s3 cp --only-show-errors --recursive $RAW/ $WORK/verify/raw/"
  r "(cd $WORK/verify/raw && { command -v sha256sum >/dev/null && sha256sum -c _MANIFEST.sha256 || shasum -a 256 -c _MANIFEST.sha256; })"
  for t in airport_hubs country_connectivity airline_network; do
    aws s3 cp --only-show-errors "$BASE/gold/$t.csv" "$WORK/verify/gold/$t.csv"
  done
  aws s3 cp --only-show-errors "$BASE/silver/_quality/quality_report.json" "$WORK/verify/quality_report.json"
  r "python3 -I src/verify/verify_independent.py --raw $WORK/verify/raw --gold $WORK/verify/gold \
      --quality $WORK/verify/quality_report.json --out $OUT_DIR/verification_report.json"
  local rc=$?
  r "aws s3 cp --only-show-errors $OUT_DIR/verification_report.json $BASE/verification/verification_report.json"
  return $rc
}

# ------------------------------------------------------------------ 5. mesures
step_bench() {
  r "$SPARK_SUBMIT --master 'local[*]' --driver-memory 1g src/bench/bench_spark.py 2> $WORK/bench.stderr.log" || {
    tail -40 "$WORK/bench.stderr.log"; return 1; }
  [ -f "$WORK/verify/raw/routes.dat" ] || aws s3 cp --only-show-errors "$RAW/routes.dat" "$WORK/verify/raw/routes.dat"
  r "uv run --frozen python src/bench/bench_duckdb.py --raw-local $WORK/verify/raw"
}

# ------------------------------------------------------------------ 6. preuves
step_evidence() {
  r "aws s3 ls s3://$LAB_BUCKET_NAME/$PROJECT_PREFIX/"
  for layer in raw silver gold verification bench; do
    r "aws s3 ls --recursive --human-readable --summarize $BASE/$layer/ | tail -n 40"
  done
  r 'kubectl get jobs,pods -o wide'
}

STEPS=("$@"); [ ${#STEPS[@]} -eq 0 ] || [ "${STEPS[0]}" = all ] && STEPS=(ingest silver gold verify bench evidence)
num() { case $1 in ingest) echo 01;; silver) echo 02;; gold) echo 03;; verify) echo 04;; bench) echo 05;; evidence) echo 06;; esac; }
for step in "${STEPS[@]}"; do
  [ -n "$(num "$step")" ] || { echo "Étape inconnue : $step"; exit 2; }
  log="$OUT_DIR/$(num "$step")_$step.log"
  start=$(date +%s)
  { header "$step"; "step_$step"; rc=$?; echo; echo "[$step] code retour $rc, durée $(( $(date +%s) - start )) s"; exit $rc; } 2>&1 | tee "$log"
  rc=${PIPESTATUS[0]}
  if [ "$rc" -ne 0 ]; then
    echo "Échec de l'étape $step (voir $log). Reprise : INGEST_DATE=$INGEST_DATE bash src/run_pipeline.sh $step ..."
    exit "$rc"
  fi
done
aws s3 cp --only-show-errors --recursive "$OUT_DIR/" "$BASE/logs/" && echo "Journaux copiés vers $BASE/logs/"
echo "Pipeline terminé : ${STEPS[*]} (ingest_date=$INGEST_DATE). Journaux dans $OUT_DIR/"
