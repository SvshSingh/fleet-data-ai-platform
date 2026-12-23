#!/usr/bin/env bash
# Delete everything the other scripts created. Asks first.
source "$(dirname "$0")/env.sh"
read -rp "Delete the fleet platform, including dataset $DATASET, from project $PROJECT? [y/N] " ok
[ "$ok" = y ] || exit 0
for id in $(gcloud dataflow jobs list --region "$REGION" --status=active --filter="name~^fleet-telemetry-" --format='value(id)'); do
  gcloud dataflow jobs cancel "$id" --region "$REGION"
done
for config in $(bq ls --transfer_config --transfer_location="$REGION" --format=json | python3 -c 'import json,sys; [print(c["name"]) for c in json.load(sys.stdin) if c.get("displayName") == "fleet nightly KPIs"]'); do
  bq rm -f --transfer_config "$config"
done
gcloud run services delete fleet-api --region "$REGION" --quiet || true
gcloud pubsub subscriptions delete "$SUBSCRIPTION" --quiet || true
gcloud pubsub topics delete "$TOPIC" --quiet || true
gcloud storage rm -r "gs://$BUCKET" --quiet || true
bq rm -r -f --dataset "$PROJECT:$DATASET"
for sa in "$WORKER_SA" "$API_SA" "$KPI_SA"; do gcloud iam service-accounts delete "$sa" --quiet || true; done
