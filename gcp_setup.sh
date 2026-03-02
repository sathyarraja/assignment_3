#!/bin/bash
# =============================================================
# Assignment 3: GCP Data Lake Setup Script
# Financial Services Data Lake on Google Cloud Platform
# =============================================================

set -e  # Exit on error

# ─── CONFIGURATION ────────────────────────────────────────────
PROJECT_ID="financial-datalake-$(date +%Y%m%d)"
PROJECT_NAME="Financial Data Lake"
REGION="us-central1"
BILLING_ACCOUNT=""   # Fill in: gcloud billing accounts list
ENV="dev"

# Bucket names follow convention: {project}-{env}-{layer}
BUCKET_BRONZE="${PROJECT_ID}-${ENV}-bronze"
BUCKET_SILVER="${PROJECT_ID}-${ENV}-silver"
BUCKET_GOLD="${PROJECT_ID}-${ENV}-gold"

SA_NAME="datalake-service-account"
SA_EMAIL="${SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"

echo "========================================="
echo " GCP Financial Data Lake Setup"
echo "========================================="

# ─── PART A: GCP FOUNDATION ───────────────────────────────────

# Q1: Create GCP project and enable billing
echo "[1/6] Setting up GCP project..."
if gcloud projects describe "${PROJECT_ID}" &>/dev/null; then
  echo "Project ${PROJECT_ID} already exists, skipping creation."
else
  gcloud projects create "${PROJECT_ID}" --name="${PROJECT_NAME}"
fi
gcloud config set project "${PROJECT_ID}"

# Enable billing (replace BILLING_ACCOUNT_ID with your account)
if [ -n "$BILLING_ACCOUNT" ]; then
  gcloud billing projects link "${PROJECT_ID}" --billing-account="${BILLING_ACCOUNT}"
fi

# Enable required APIs
echo "Enabling required APIs..."
gcloud services enable \
  storage.googleapis.com \
  bigquery.googleapis.com \
  cloudfunctions.googleapis.com \
  pubsub.googleapis.com \
  cloudscheduler.googleapis.com \
  logging.googleapis.com \
  monitoring.googleapis.com \
  cloudbuild.googleapis.com

# Setup billing alerts: 50%, 80%, 100% thresholds
echo "Billing alerts: set up manually in GCP Console (console.cloud.google.com/billing)"
echo "  -> Create Budget -> Name: DataLake Budget Alert -> Amount: 300 USD"
echo "  -> Thresholds: 50%, 80%, 100% -> Save"
echo "Skipping budget CLI setup."

# Q2: Design IAM roles
echo "[2/6] Setting up IAM roles..."

# Get the current logged-in user
CURRENT_USER=$(gcloud config get-value account)
echo "Assigning roles to current user: ${CURRENT_USER}"

# Data Engineer roles (assigned to current user for demo)
gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
  --member="user:${CURRENT_USER}" \
  --role="roles/storage.objectAdmin"

gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
  --member="user:${CURRENT_USER}" \
  --role="roles/bigquery.dataEditor"

gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
  --member="user:${CURRENT_USER}" \
  --role="roles/bigquery.jobUser"

echo "IAM roles assigned to ${CURRENT_USER}"
echo "Note: In production, assign to groups: data-engineers@, data-analysts@, data-admins@"

# Q3: Create 3 Cloud Storage buckets
echo "[3/6] Creating storage buckets..."

create_bucket_if_not_exists() {
  local BUCKET=$1
  local CLASS=$2
  if gsutil ls "gs://${BUCKET}" &>/dev/null; then
    echo "Bucket gs://${BUCKET} already exists, skipping."
  else
    gcloud storage buckets create "gs://${BUCKET}" \
      --location="${REGION}" \
      --default-storage-class="${CLASS}" \
      --uniform-bucket-level-access
    echo "Created gs://${BUCKET}"
  fi
}

create_bucket_if_not_exists "${BUCKET_BRONZE}" "STANDARD"
create_bucket_if_not_exists "${BUCKET_SILVER}" "STANDARD"
create_bucket_if_not_exists "${BUCKET_GOLD}"   "STANDARD"

# Q4: Implement bucket lifecycle policies
echo "[4/6] Setting lifecycle policies..."

# Bronze: delete after 90 days
cat > /tmp/bronze_lifecycle.json << 'EOF'
{
  "lifecycle": {
    "rule": [
      {
        "action": { "type": "Delete" },
        "condition": { "age": 90 }
      }
    ]
  }
}
EOF
gsutil lifecycle set /tmp/bronze_lifecycle.json "gs://${BUCKET_BRONZE}"

# Silver: move to Nearline after 30 days
cat > /tmp/silver_lifecycle.json << 'EOF'
{
  "lifecycle": {
    "rule": [
      {
        "action": {
          "type": "SetStorageClass",
          "storageClass": "NEARLINE"
        },
        "condition": { "age": 30 }
      }
    ]
  }
}
EOF
gsutil lifecycle set /tmp/silver_lifecycle.json "gs://${BUCKET_SILVER}"

# Q5: Setup service account for programmatic access
echo "[5/6] Creating service account..."

if gcloud iam service-accounts describe "${SA_EMAIL}" &>/dev/null; then
  echo "Service account ${SA_EMAIL} already exists, skipping."
else
  gcloud iam service-accounts create "${SA_NAME}" \
    --display-name="Data Lake Service Account" \
    --description="Programmatic access for data lake pipelines"
fi

# Grant storage admin on all three buckets
for BUCKET in "${BUCKET_BRONZE}" "${BUCKET_SILVER}" "${BUCKET_GOLD}"; do
  gsutil iam ch "serviceAccount:${SA_EMAIL}:roles/storage.objectAdmin" "gs://${BUCKET}"
done

# Grant BigQuery access
gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
  --member="serviceAccount:${SA_EMAIL}" \
  --role="roles/bigquery.dataEditor"

gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
  --member="serviceAccount:${SA_EMAIL}" \
  --role="roles/bigquery.jobUser"

# Generate JSON key
gcloud iam service-accounts keys create ./datalake-sa-key.json \
  --iam-account="${SA_EMAIL}"

echo "Service account key saved to: ./datalake-sa-key.json"
echo "WARNING: Keep this key secure! Add to .gitignore"

# Test with gsutil
export GOOGLE_APPLICATION_CREDENTIALS="./datalake-sa-key.json"
echo "Test upload..." > /tmp/test.txt
gsutil cp /tmp/test.txt "gs://${BUCKET_BRONZE}/test/connectivity_test.txt"
echo "Service account connectivity test PASSED"

# Q6: Configure Cloud Logging alert for failed file uploads
echo "[6/6] Configuring Cloud Logging and alerts..."

# Create log-based metric for failed uploads
gcloud logging metrics create failed_uploads \
  --description="Count of failed GCS upload operations" \
  --log-filter='resource.type="gcs_bucket" AND protoPayload.methodName="storage.objects.create" AND severity="ERROR"' 2>/dev/null \
  || echo "Metric failed_uploads already exists, skipping."

# Create alerting policy
cat > /tmp/alert_policy.json << 'ALERT_EOF'
{
  "displayName": "Failed File Uploads Alert",
  "conditions": [
    {
      "displayName": "Failed uploads > 0",
      "conditionThreshold": {
        "filter": "metric.type=\"logging.googleapis.com/user/failed_uploads\" AND resource.type=\"global\"",
        "comparison": "COMPARISON_GT",
        "thresholdValue": 0,
        "duration": "60s",
        "aggregations": [
          {
            "alignmentPeriod": "60s",
            "perSeriesAligner": "ALIGN_RATE"
          }
        ]
      }
    }
  ],
  "combiner": "OR"
}
ALERT_EOF
gcloud alpha monitoring policies create --policy-from-file=/tmp/alert_policy.json \
  || echo "Alert policy already exists or skipped."

echo ""
echo "========================================="
echo " Foundation Setup Complete!"
echo "========================================="

# ─── PART D: HANDS-ON IMPLEMENTATION ──────────────────────────

# Q7: Create medallion architecture folder structure
echo "Creating medallion folder structure..."
SOURCES=("mutual_funds" "market_vix" "sec_statements")
DATE=$(date +%Y%m%d)

for SOURCE in "${SOURCES[@]}"; do
  # Bronze: raw data partitioned by date
  gsutil -q cp /dev/null "gs://${BUCKET_BRONZE}/raw/${SOURCE}/year=$(date +%Y)/month=$(date +%m)/day=$(date +%d)/.keep"

  # Silver: cleaned/validated
  gsutil -q cp /dev/null "gs://${BUCKET_SILVER}/cleaned/${SOURCE}/year=$(date +%Y)/month=$(date +%m)/.keep"

  # Gold: aggregated
  gsutil -q cp /dev/null "gs://${BUCKET_GOLD}/aggregated/${SOURCE}/.keep"
done

echo "Folder structure created in all buckets."

# Q23: Upload datasets using parallel uploads
echo "Uploading datasets with parallel gsutil..."

# Download sample datasets first (assumes you've downloaded from Kaggle/GitHub)
# Mutual Funds dataset
if [ -f "./datasets/mutual_funds.csv" ]; then
  gsutil -m cp -r ./datasets/mutual_funds.csv \
    "gs://${BUCKET_BRONZE}/raw/mutual_funds/year=$(date +%Y)/month=$(date +%m)/day=$(date +%d)/mutual_funds_$(date +%Y%m%d)_v1.csv"
fi

# VIX data
if [ -d "./datasets/finance-vix/" ]; then
  gsutil -m cp -r ./datasets/finance-vix/ \
    "gs://${BUCKET_BRONZE}/raw/market_vix/year=$(date +%Y)/month=$(date +%m)/day=$(date +%d)/"
fi

# Q25: Demonstrate gcloud CLI operations
echo ""
echo "=== CLI Operations Demo ==="

# Create bucket (already done above, this shows the pattern)
echo "# Create bucket:"
echo "gcloud storage buckets create gs://${BUCKET_BRONZE} --location=${REGION}"

# Upload file
echo "# Upload file:"
echo "gsutil cp localfile.csv gs://${BUCKET_BRONZE}/raw/source/file.csv"

# Set permissions
echo "# Set permissions:"
echo "gsutil iam ch serviceAccount:${SA_EMAIL}:roles/storage.objectAdmin gs://${BUCKET_BRONZE}"

# List files
echo "# List files:"
gsutil ls "gs://${BUCKET_BRONZE}/"

# Q26: Create BigQuery external table pointing to Parquet files in GCS
echo ""
echo "Setting up BigQuery external table..."
bq mk --dataset "${PROJECT_ID}:financial_data"

bq mk --external_table_definition=@PARQUET="gs://${BUCKET_GOLD}/aggregated/mutual_funds/*.parquet" \
  "${PROJECT_ID}:financial_data.mutual_funds_ext"

echo "External table created. Query example:"
echo "SELECT * FROM \`${PROJECT_ID}.financial_data.mutual_funds_ext\` LIMIT 10"

# Q27: Setup Cloud Pub/Sub for event-driven ingestion
echo ""
echo "Setting up Pub/Sub..."
gcloud pubsub topics create data-ingestion-topic
gcloud pubsub subscriptions create data-ingestion-sub \
  --topic=data-ingestion-topic \
  --ack-deadline=60

# Add GCS notification to publish to Pub/Sub on new uploads
gsutil notification create \
  -t data-ingestion-topic \
  -f json \
  -e OBJECT_FINALIZE \
  "gs://${BUCKET_BRONZE}"

echo "Pub/Sub topic and GCS notifications configured."

# Q28: Create Cloud Scheduler job for daily processing at 2 AM UTC
echo ""
echo "Setting up Cloud Scheduler..."
gcloud scheduler jobs create http daily-data-processing \
  --location="${REGION}" \
  --schedule="0 2 * * *" \
  --uri="https://${REGION}-${PROJECT_ID}.cloudfunctions.net/processData" \
  --http-method=POST \
  --message-body='{"trigger":"scheduled","layer":"bronze_to_silver"}' \
  --time-zone="UTC" \
  --description="Daily data processing job at 2 AM UTC"

echo ""
echo "========================================="
echo " Full Setup Complete!"
echo "========================================="
echo "Project ID:    ${PROJECT_ID}"
echo "Bronze bucket: gs://${BUCKET_BRONZE}"
echo "Silver bucket: gs://${BUCKET_SILVER}"
echo "Gold bucket:   gs://${BUCKET_GOLD}"
echo "Service Acct:  ${SA_EMAIL}"
echo "========================================="
