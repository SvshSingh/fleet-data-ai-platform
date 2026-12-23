#!/usr/bin/env bash
# Start the streaming job, publish for MINUTES (default 10), measure, and always stop it.
# This is the only part that costs money by the hour, so stopping is not left to you.
source "$(dirname "$0")/env.sh"
MINUTES="${MINUTES:-10}"; RATE="${RATE:-100}"; JOB="fleet-telemetry-$(date +%s)"

stop() {
  ID=$(gcloud dataflow jobs list --region "$REGION" --status=active --filter="name=$JOB" --format='value(id)')
  [ -z "$ID" ] || { echo "Draining $JOB"; gcloud dataflow jobs drain "$ID" --region "$REGION"; }
}
trap stop EXIT

python3 -m pipeline.main --project "$PROJECT" --region "$REGION" --dataset "$DATASET" \
  --subscription "$SUBSCRIPTION" --runner DataflowRunner --job_name "$JOB" \
  --temp_location "gs://$BUCKET/tmp" --staging_location "gs://$BUCKET/staging" \
  --service_account_email "$WORKER_SA" --setup_file ./setup.py --no_wait_until_finish \
  --enable_streaming_engine --worker_machine_type n1-standard-1 --num_workers 1 --max_num_workers 2

echo "Waiting 5 minutes for the workers to start"; sleep 300
python3 -m fleet.simulator publish --project "$PROJECT" --topic "$TOPIC" --rate "$RATE" --seconds $((MINUTES * 60))
sleep 180  # let the last windows close
python3 -m tools.bq stream-stats --project "$PROJECT" --dataset "$DATASET" --location "$REGION"
