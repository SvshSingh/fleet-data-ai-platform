#!/usr/bin/env bash
# APIs, service accounts, Pub/Sub, bucket, tables, history. Safe to run again.
source "$(dirname "$0")/env.sh"

gcloud services enable pubsub.googleapis.com dataflow.googleapis.com bigquery.googleapis.com \
  aiplatform.googleapis.com run.googleapis.com cloudbuild.googleapis.com \
  artifactregistry.googleapis.com bigquerydatatransfer.googleapis.com compute.googleapis.com

for name in fleet-dataflow fleet-api fleet-kpi; do
  gcloud iam service-accounts describe "$name@$PROJECT.iam.gserviceaccount.com" >/dev/null 2>&1 \
    || gcloud iam service-accounts create "$name"
done
sleep 10  # a new service account takes a moment to be visible to IAM

grant() { gcloud projects add-iam-policy-binding "$PROJECT" --member="serviceAccount:$1" \
  --role="$2" --condition=None --quiet >/dev/null; }
grant "$WORKER_SA" roles/dataflow.worker
grant "$WORKER_SA" roles/pubsub.subscriber
grant "$WORKER_SA" roles/pubsub.viewer
grant "$WORKER_SA" roles/bigquery.jobUser
grant "$KPI_SA" roles/bigquery.jobUser
grant "$API_SA" roles/bigquery.jobUser
grant "$API_SA" roles/aiplatform.user

gcloud pubsub topics describe "$TOPIC" >/dev/null 2>&1 || gcloud pubsub topics create "$TOPIC"
gcloud pubsub subscriptions describe "$SUBSCRIPTION" >/dev/null 2>&1 \
  || gcloud pubsub subscriptions create "$SUBSCRIPTION" --topic="$TOPIC" \
       --ack-deadline=60 --message-retention-duration=1d
gcloud storage buckets describe "gs://$BUCKET" >/dev/null 2>&1 \
  || gcloud storage buckets create "gs://$BUCKET" --location="$REGION" --uniform-bucket-level-access
gcloud storage buckets add-iam-policy-binding "gs://$BUCKET" \
  --member="serviceAccount:$WORKER_SA" --role=roles/storage.objectAdmin >/dev/null

python3 -m tools.bq setup --project "$PROJECT" --dataset "$DATASET" --location "$REGION"
# Write access on this dataset only for the two jobs; the API can only read it.
for pair in "$WORKER_SA:roles/bigquery.dataEditor" "$KPI_SA:roles/bigquery.dataEditor" \
            "$API_SA:roles/bigquery.dataViewer"; do
  bq query --use_legacy_sql=false --location="$REGION" --quiet \
    "GRANT \`${pair#*:}\` ON SCHEMA \`$PROJECT.$DATASET\` TO 'serviceAccount:${pair%%:*}'"
done
python3 -m tools.bq load --project "$PROJECT" --dataset "$DATASET" --location "$REGION"
