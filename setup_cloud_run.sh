#!/usr/bin/env bash
# JobBeacon — one-time Google Cloud setup for Cloud Run Jobs
# Run this script line-by-line (or paste sections into Google Cloud Shell).
# Never paste secrets into this file — they are injected via Secret Manager.

set -euo pipefail

# ── 0. Configuration — edit these ─────────────────────────────────────────────
PROJECT_ID="jobbeacon-prod"          # change to your GCP project ID (or create one)
REGION="asia-south1"                 # Mumbai — closest to India tier-1 cities
REPO="jobbeacon-repo"                # Artifact Registry repo name
IMAGE="jobbeacon"                    # Docker image name
JOB_NAME="jobbeacon-radar"           # Cloud Run Job name
BUCKET="jobbeacon-state-${PROJECT_ID}"  # GCS bucket for state files
SA_NAME="jobbeacon-runner"           # Service account name
SCHEDULE="4,14,24,34,44,54 * * * *" # every 10 minutes (matches GitHub Actions timing)

# ── 1. Install gcloud CLI (if not installed) ───────────────────────────────────
# On Mac, run:
#   brew install --cask google-cloud-sdk
# Then:
#   gcloud init
# Or use Google Cloud Shell at https://console.cloud.google.com (no install needed).

# ── 2. Set project ─────────────────────────────────────────────────────────────
gcloud config set project "${PROJECT_ID}"

# ── 3. Enable required APIs ────────────────────────────────────────────────────
gcloud services enable \
  run.googleapis.com \
  cloudscheduler.googleapis.com \
  secretmanager.googleapis.com \
  storage.googleapis.com \
  artifactregistry.googleapis.com

echo "APIs enabled."

# ── 4. Create service account ─────────────────────────────────────────────────
gcloud iam service-accounts create "${SA_NAME}" \
  --display-name "JobBeacon Cloud Run runner"

SA_EMAIL="${SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"

# Grant GCS access (read/write state bucket)
gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
  --member "serviceAccount:${SA_EMAIL}" \
  --role "roles/storage.objectAdmin"

# Grant Secret Manager access (read secrets at runtime)
gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
  --member "serviceAccount:${SA_EMAIL}" \
  --role "roles/secretmanager.secretAccessor"

echo "Service account created: ${SA_EMAIL}"

# ── 5. Create GCS bucket (state storage) ──────────────────────────────────────
gcloud storage buckets create "gs://${BUCKET}" \
  --location="${REGION}" \
  --uniform-bucket-level-access

echo "Bucket created: gs://${BUCKET}"

# ── 6. Store secrets in Secret Manager ────────────────────────────────────────
# You will be prompted to type each value — it will NOT be visible in logs.

echo ""
echo "=== Creating secret: TELEGRAM_BOT_TOKEN ==="
echo "Paste your Telegram bot token at the prompt, then press Ctrl+D:"
gcloud secrets create TELEGRAM_BOT_TOKEN --replication-policy="automatic"
gcloud secrets versions add TELEGRAM_BOT_TOKEN --data-file=-

echo ""
echo "=== Creating secret: TELEGRAM_CHAT_ID ==="
echo "Paste your Telegram chat ID at the prompt, then press Ctrl+D:"
gcloud secrets create TELEGRAM_CHAT_ID --replication-policy="automatic"
gcloud secrets versions add TELEGRAM_CHAT_ID --data-file=-

echo ""
echo "=== Creating secret: GEMINI_API_KEY ==="
echo "Paste your Gemini API key at the prompt, then press Ctrl+D:"
gcloud secrets create GEMINI_API_KEY --replication-policy="automatic"
gcloud secrets versions add GEMINI_API_KEY --data-file=-

echo "Secrets stored in Secret Manager."

# ── 7. Create Artifact Registry repository ────────────────────────────────────
gcloud artifacts repositories create "${REPO}" \
  --repository-format=docker \
  --location="${REGION}" \
  --description="JobBeacon Docker images"

echo "Artifact Registry repo created."

# ── 8. Build and push Docker image ────────────────────────────────────────────
# Run these from inside ~/job-radar/

cd "$(dirname "$0")"   # move to the script's directory (job-radar/)

gcloud auth configure-docker "${REGION}-docker.pkg.dev" --quiet

IMAGE_URI="${REGION}-docker.pkg.dev/${PROJECT_ID}/${REPO}/${IMAGE}:latest"

docker build -t "${IMAGE_URI}" .
docker push "${IMAGE_URI}"

echo "Image pushed: ${IMAGE_URI}"

# ── 9. Create Cloud Run Job ────────────────────────────────────────────────────
gcloud run jobs create "${JOB_NAME}" \
  --image="${IMAGE_URI}" \
  --region="${REGION}" \
  --service-account="${SA_EMAIL}" \
  --task-timeout=300 \
  --max-retries=1 \
  --memory=512Mi \
  --cpu=1 \
  --set-env-vars="GCS_BUCKET=${BUCKET}" \
  --set-secrets="TELEGRAM_BOT_TOKEN=TELEGRAM_BOT_TOKEN:latest,TELEGRAM_CHAT_ID=TELEGRAM_CHAT_ID:latest,GEMINI_API_KEY=GEMINI_API_KEY:latest"

echo "Cloud Run Job created: ${JOB_NAME}"

# ── 10. Test the job manually ──────────────────────────────────────────────────
echo ""
echo "Running a one-off test execution..."
gcloud run jobs execute "${JOB_NAME}" --region="${REGION}" --wait

echo "Test run complete. Check Telegram for alerts."

# ── 11. Create Cloud Scheduler trigger ────────────────────────────────────────
# Grant Cloud Scheduler permission to invoke Cloud Run Jobs
SCHEDULER_SA="service-$(gcloud projects describe ${PROJECT_ID} --format='value(projectNumber)')@gcp-sa-cloudscheduler.iam.gserviceaccount.com"

gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
  --member "serviceAccount:${SCHEDULER_SA}" \
  --role "roles/run.invoker"

gcloud scheduler jobs create http "jobbeacon-schedule" \
  --location="${REGION}" \
  --schedule="${SCHEDULE}" \
  --time-zone="UTC" \
  --uri="https://${REGION}-run.googleapis.com/apis/run.googleapis.com/v1/namespaces/${PROJECT_ID}/jobs/${JOB_NAME}:run" \
  --http-method=POST \
  --oauth-service-account-email="${SA_EMAIL}" \
  --message-body="{}"

echo ""
echo "==================================================================="
echo "Cloud Scheduler created — JobBeacon will run every 10 minutes 24/7"
echo "==================================================================="
echo ""
echo "Useful commands:"
echo "  View logs:    gcloud run jobs executions list --job=${JOB_NAME} --region=${REGION}"
echo "  Manual run:   gcloud run jobs execute ${JOB_NAME} --region=${REGION} --wait"
echo "  Update image: docker build -t ${IMAGE_URI} . && docker push ${IMAGE_URI}"
echo "                gcloud run jobs update ${JOB_NAME} --region=${REGION} --image=${IMAGE_URI}"
echo ""
echo "NEXT: disable (not delete) the GitHub Actions workflow once Cloud Run is confirmed working."
echo "  In GitHub: Settings → Actions → Workflows → JobBeacon Radar → Disable workflow"
