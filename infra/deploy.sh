#!/usr/bin/env bash
# Nightly KPI query, fault model and API. None of these costs anything while idle.
source "$(dirname "$0")/env.sh"

python3 -m tools.bq train --project "$PROJECT" --dataset "$DATASET" --location "$REGION"

if ! bq ls --transfer_config --transfer_location="$REGION" | grep -q "fleet nightly KPIs"; then
  bq mk --transfer_config --data_source=scheduled_query --location="$REGION" \
    --display_name="fleet nightly KPIs" \
    --schedule="every day 00:30" --service_account_name="$KPI_SA" \
    --params="$(python3 -m tools.bq nightly-sql --dataset "$DATASET" | python3 -c 'import json,sys; print(json.dumps({"query": sys.stdin.read()}))')"
fi

# Private: callers need an identity token. A public URL would let anyone spend Gemini quota.
gcloud run deploy fleet-api --source . --region "$REGION" --service-account "$API_SA" \
  --no-allow-unauthenticated --min-instances 0 --max-instances 2 --memory 512Mi \
  --set-env-vars "GOOGLE_CLOUD_PROJECT=$PROJECT,DATASET=$DATASET,BQ_LOCATION=$REGION"

URL=$(gcloud run services describe fleet-api --region "$REGION" --format='value(status.url)')
curl -fsS -H "Authorization: Bearer $(gcloud auth print-identity-token)" "$URL/fault-risk"; echo
echo "API: $URL"
