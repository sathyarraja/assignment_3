"""
Cloud Function: Bronze → Silver Auto-Validator (Q24 + Q29)
Triggered by GCS upload to bronze bucket.
Validates schema and moves valid files to silver bucket.
"""

import json
import os
import re
import csv
import io
import functions_framework
from google.cloud import storage
from google.events.cloud import storage as storage_events
from datetime import datetime

storage_client = storage.Client()

# ─── CONFIGURATION ────────────────────────────────────────────
BRONZE_BUCKET = os.environ.get("BRONZE_BUCKET", "financial-datalake-dev-bronze")
SILVER_BUCKET = os.environ.get("SILVER_BUCKET", "financial-datalake-dev-silver")

# Expected schemas per source (Q29: schema validation)
SCHEMAS = {
    "mutual_funds": {
        "required_columns": ["fund_id", "fund_name", "net_assets", "return_ytd", "date"],
        "column_types": {
            "fund_id": str,
            "net_assets": float,
            "return_ytd": float,
        },
        "max_null_pct": 0.1,  # max 10% nulls allowed
    },
    "market_vix": {
        "required_columns": ["Date", "VIX Open", "VIX High", "VIX Low", "VIX Close"],
        "column_types": {
            "VIX Open": float,
            "VIX Close": float,
        },
        "max_null_pct": 0.05,
    },
    "sec_statements": {
        "required_columns": ["cik", "entity_name", "form", "period_of_report", "value"],
        "column_types": {
            "value": float,
        },
        "max_null_pct": 0.2,
    },
}

NAMING_PATTERN = re.compile(
    r"^(?P<source>[a-z_]+)_(?P<entity>[a-z_]+)_(?P<date>\d{8})_(?P<version>v\d+)\.(?P<ext>csv|parquet|avro|json)$"
)


# ─── MAIN TRIGGER ─────────────────────────────────────────────
@functions_framework.cloud_event
def on_bronze_upload(cloud_event):
    """Triggered when a file is uploaded to the bronze bucket."""
    data = cloud_event.data
    bucket_name = data["bucket"]
    blob_name = data["name"]

    print(f"Processing: gs://{bucket_name}/{blob_name}")

    # Only process files in the raw/ prefix
    if not blob_name.startswith("raw/"):
        print(f"Skipping non-raw file: {blob_name}")
        return

    filename = blob_name.split("/")[-1]
    source = detect_source(blob_name)

    # Run validations
    validation_result = validate_file(bucket_name, blob_name, filename, source)

    if validation_result["valid"]:
        promote_to_silver(bucket_name, blob_name, source)
        log_result(blob_name, "SUCCESS", validation_result)
    else:
        quarantine_file(bucket_name, blob_name, validation_result)
        log_result(blob_name, "FAILED", validation_result)


# ─── VALIDATION (Q29) ─────────────────────────────────────────
def validate_file(bucket_name: str, blob_name: str, filename: str, source: str) -> dict:
    """Validate file schema before promoting bronze → silver."""
    errors = []
    warnings = []

    # 1. Validate naming convention: {source}_{entity}_{YYYYMMDD}_{version}.{ext}
    match = NAMING_PATTERN.match(filename)
    if not match:
        errors.append(
            f"Naming convention violation. Expected: {{source}}_{{entity}}_{{YYYYMMDD}}_{{version}}.{{ext}}, Got: {filename}"
        )
    else:
        date_str = match.group("date")
        try:
            datetime.strptime(date_str, "%Y%m%d")
        except ValueError:
            errors.append(f"Invalid date in filename: {date_str}")

    # 2. Check file is not empty
    bucket = storage_client.bucket(bucket_name)
    blob = bucket.blob(blob_name)
    blob.reload()

    if blob.size == 0:
        errors.append("File is empty (0 bytes)")
        return {"valid": False, "errors": errors, "warnings": warnings, "rows": 0}

    if blob.size > 5 * 1024 * 1024 * 1024:  # 5GB limit
        warnings.append(f"Large file detected: {blob.size / 1e9:.2f} GB")

    # 3. For CSV files: validate schema
    if filename.endswith(".csv") and source in SCHEMAS:
        schema_errors, schema_warnings, row_count = validate_csv_schema(
            bucket, blob_name, source
        )
        errors.extend(schema_errors)
        warnings.extend(schema_warnings)
    else:
        row_count = -1  # Not checked for non-CSV

    return {
        "valid": len(errors) == 0,
        "errors": errors,
        "warnings": warnings,
        "rows": row_count,
        "file_size_bytes": blob.size,
        "source": source,
    }


def validate_csv_schema(bucket, blob_name: str, source: str) -> tuple:
    """Validate CSV column names, types, and null percentages."""
    errors = []
    warnings = []
    schema = SCHEMAS[source]

    blob = bucket.blob(blob_name)
    # Read first 5MB to check schema (avoid loading huge files)
    content = blob.download_as_bytes(start=0, end=min(5 * 1024 * 1024, blob.size - 1))
    text = content.decode("utf-8", errors="replace")

    reader = csv.DictReader(io.StringIO(text))
    try:
        fieldnames = reader.fieldnames or []
    except Exception as e:
        errors.append(f"Could not parse CSV headers: {e}")
        return errors, warnings, 0

    # Check required columns
    missing = [col for col in schema["required_columns"] if col not in fieldnames]
    if missing:
        errors.append(f"Missing required columns: {missing}")

    # Check column types and null rates
    null_counts = {col: 0 for col in fieldnames}
    row_count = 0

    for row in reader:
        row_count += 1
        if row_count > 10000:  # Sample first 10k rows
            break

        for col, expected_type in schema.get("column_types", {}).items():
            if col not in row:
                continue
            val = row[col].strip()
            if val == "" or val.lower() in ("null", "none", "na", "n/a"):
                null_counts[col] = null_counts.get(col, 0) + 1
                continue
            try:
                expected_type(val)
            except (ValueError, TypeError):
                errors.append(f"Type error in column '{col}': cannot cast '{val}' to {expected_type.__name__}")
                break

    # Check null percentages
    if row_count > 0:
        max_null_pct = schema.get("max_null_pct", 0.1)
        for col, null_count in null_counts.items():
            null_pct = null_count / row_count
            if null_pct > max_null_pct:
                warnings.append(
                    f"High null rate in column '{col}': {null_pct:.1%} (max: {max_null_pct:.1%})"
                )

    return errors, warnings, row_count


# ─── SOURCE DETECTION ─────────────────────────────────────────
def detect_source(blob_name: str) -> str:
    """Detect data source from blob path."""
    for source in SCHEMAS:
        if source in blob_name:
            return source
    return "unknown"


# ─── PROMOTION TO SILVER ───────────────────────────────────────
def promote_to_silver(bronze_bucket_name: str, blob_name: str, source: str):
    """Copy validated file from bronze to silver with partitioned path."""
    now = datetime.utcnow()
    filename = blob_name.split("/")[-1]

    # Silver path: cleaned/{source}/year=YYYY/month=MM/{filename}
    silver_path = (
        f"cleaned/{source}/year={now.year}/month={now.month:02d}/{filename}"
    )

    bronze_bucket = storage_client.bucket(bronze_bucket_name)
    silver_bucket = storage_client.bucket(SILVER_BUCKET)

    source_blob = bronze_bucket.blob(blob_name)
    bronze_bucket.copy_blob(source_blob, silver_bucket, silver_path)

    print(f"Promoted to silver: gs://{SILVER_BUCKET}/{silver_path}")


# ─── QUARANTINE ───────────────────────────────────────────────
def quarantine_file(bucket_name: str, blob_name: str, result: dict):
    """Move invalid files to quarantine folder with error metadata."""
    bucket = storage_client.bucket(bucket_name)
    source_blob = bucket.blob(blob_name)
    filename = blob_name.split("/")[-1]

    quarantine_path = f"quarantine/{datetime.utcnow().strftime('%Y%m%d')}/{filename}"
    bucket.copy_blob(source_blob, bucket, quarantine_path)

    # Write error metadata
    error_blob = bucket.blob(quarantine_path + ".errors.json")
    error_blob.upload_from_string(
        json.dumps(result, indent=2),
        content_type="application/json"
    )

    print(f"Quarantined: gs://{bucket_name}/{quarantine_path}")
    print(f"Errors: {result['errors']}")


# ─── LOGGING ──────────────────────────────────────────────────
def log_result(blob_name: str, status: str, result: dict):
    """Structured log for Cloud Logging / dashboards (Q30)."""
    print(json.dumps({
        "severity": "INFO" if status == "SUCCESS" else "WARNING",
        "status": status,
        "file": blob_name,
        "source": result.get("source", "unknown"),
        "rows_checked": result.get("rows", 0),
        "file_size_bytes": result.get("file_size_bytes", 0),
        "errors": result.get("errors", []),
        "warnings": result.get("warnings", []),
        "timestamp": datetime.utcnow().isoformat(),
    }))
