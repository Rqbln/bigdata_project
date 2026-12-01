#!/usr/bin/env sh
# Ingestion de la couche raw : télécharge les fichiers OpenFlights à un commit figé,
# vérifie leur empreinte SHA-256, puis les dépose tels quels sur S3.
# Exécuté par le Job Kubernetes k8s/job-ingest-raw.yaml (image amazon/aws-cli),
# ou directement depuis le service VS Code d'Onyxia (repli, même script).
#
# Variables attendues : LAB_BUCKET_NAME, INGEST_DATE, AWS_* (identifiants + AWS_ENDPOINT_URL)
# Variables optionnelles : PROJECT_PREFIX, OPENFLIGHTS_COMMIT, WORK_DIR
set -eu

PROJECT_PREFIX="${PROJECT_PREFIX:-project/openflights}"
# Dernier commit du dépôt jpatokal/openflights au 2026-12-01 ; les fichiers data/*.dat n'ont plus changé depuis 2017
OPENFLIGHTS_COMMIT="${OPENFLIGHTS_COMMIT:-ca55d419b8897f9e12891a9cc0ab4bc45c8b7346}"
BASE_URL="https://raw.githubusercontent.com/jpatokal/openflights/${OPENFLIGHTS_COMMIT}/data"
WORK_DIR="${WORK_DIR:-/tmp/openflights-raw}"
DEST="s3://${LAB_BUCKET_NAME}/${PROJECT_PREFIX}/raw/ingest_date=${INGEST_DATE}"

mkdir -p "$WORK_DIR"
cd "$WORK_DIR"
echo "[ingest] $(date -u '+%Y-%m-%d %H:%M:%S UTC') | hôte $(cat /proc/sys/kernel/hostname 2>/dev/null || hostname) | source ${BASE_URL}"

# Empreintes attendues : la moindre modification de la source fait échouer l'ingestion
cat > expected.sha256 <<'EOF'
9387cdb38df5bd664da823f8ccb69fdd9b33a1888f5b7cca09c34a3cd9ff59f9  airports.dat
39be1a432e8b04ebc12860c29281c974a9cb52169c82b2456a835d66ab1548a1  airlines.dat
bd373706238134f619c624c606dccc74c05c2582a977c489c81de501735f2390  routes.dat
5cbd1a7da0f4f8003f595d22d80f025f483caad7a0672354ef9bc70221d348ed  countries.dat
EOF

for f in airports airlines routes countries; do
  curl -fsSL --retry 3 -o "$f.dat" "$BASE_URL/$f.dat"
done
sha256sum -c expected.sha256
total=$(cat airports.dat airlines.dat routes.dat countries.dat | wc -c)
echo "[ingest] taille brute totale : ${total} octets"

# Métadonnées de traçabilité, déposées à côté des données
cat > _SOURCE.json <<EOF
{"dataset": "OpenFlights airports/airlines/routes/countries",
 "source": "${BASE_URL}",
 "commit": "${OPENFLIGHTS_COMMIT}",
 "license": "Open Database License (ODbL) 1.0, contents under DbCL 1.0",
 "downloaded_at_utc": "$(date -u '+%Y-%m-%dT%H:%M:%SZ')",
 "total_bytes": ${total}}
EOF
cp expected.sha256 _MANIFEST.sha256

for f in airports.dat airlines.dat routes.dat countries.dat _SOURCE.json _MANIFEST.sha256; do
  aws s3 cp --only-show-errors "$f" "$DEST/$f"
done
aws s3 ls "$DEST/"
echo "[ingest] OK -> $DEST"
