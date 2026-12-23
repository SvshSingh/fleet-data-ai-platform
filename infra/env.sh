# Shared settings; every script sources this. Override by exporting before you run.
set -euo pipefail
export PROJECT="${PROJECT:-$(gcloud config get-value project 2>/dev/null)}"
export REGION="${REGION:-asia-south1}"
export DATASET="${DATASET:-fleet}"
TOPIC=fleet-telemetry
SUBSCRIPTION=fleet-telemetry-dataflow
BUCKET="${PROJECT}-fleet-dataflow"
WORKER_SA="fleet-dataflow@${PROJECT}.iam.gserviceaccount.com"
API_SA="fleet-api@${PROJECT}.iam.gserviceaccount.com"
KPI_SA="fleet-kpi@${PROJECT}.iam.gserviceaccount.com"
[ -n "$PROJECT" ] || { echo "Set a project first: gcloud config set project ID" >&2; exit 1; }
cd "$(dirname "${BASH_SOURCE[0]}")/.."
