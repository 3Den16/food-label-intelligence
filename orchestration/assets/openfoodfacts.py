"""OpenFoodFacts data ingestion assets."""

import os
from datetime import datetime
from typing import Any, Dict

import pyarrow.parquet as pq
import requests
from dagster import AssetExecutionContext
from dagster import MetadataValue as mdv
from dagster import Output, asset
from google.cloud import bigquery as bq

from orchestration.config import config
from orchestration.resources.gcp import BigQueryResource, GCSResource


@asset(
    group_name="openfoodfacts_ingestion",
    description="Download OpenFoodFacts parquet file from HuggingFace",
    compute_kind="python",
)
def download_openfoodfacts_file(context: AssetExecutionContext) -> Output[str]:
    """
    Download the OpenFoodFacts parquet file from HuggingFace.
    Returns the local file path.
    """
    # Create temp directory if it doesn't exist
    os.makedirs(config.local_temp_dir, exist_ok=True)

    # Generate filename with timestamp
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    local_filename = f"food_{timestamp}.parquet"
    local_filepath = os.path.join(config.local_temp_dir, local_filename)

    context.log.info(f"Starting download from {config.openfoodfacts_url}")
    context.log.info(f"Saving to {local_filepath}")

    try:
        # Download the file with streaming to handle large files
        response = requests.get(
            config.openfoodfacts_url,
            stream=True,
            timeout=config.download_timeout,
        )
        response.raise_for_status()

        # Get file size if available
        total_size = int(response.headers.get("content-length", 0))
        total_size_gb = total_size / (1024**3)
        context.log.info(f"Expected file size: {total_size_gb:.2f} GB")

        # Write file in chunks
        downloaded = 0
        last_log_mb = 0
        with open(local_filepath, "wb") as f:
            for chunk in response.iter_content(chunk_size=config.chunk_size):
                if chunk:
                    f.write(chunk)
                    downloaded += len(chunk)
                    # Log progress every 100MB
                    current_mb = downloaded // (100 * 1024 * 1024)
                    if current_mb > last_log_mb:
                        context.log.info(f"Downloaded: {downloaded / (1024**3):.2f} GB")
                        last_log_mb = current_mb

        file_size_mb = os.path.getsize(local_filepath) / (1024**2)
        context.log.info("Download complete.")
        context.log.info(f"File size: {file_size_mb:.2f} MB")

        # Get basic parquet metadata without loading entire file
        row_count = 0
        column_count = 0
        # Default value
        preview_metadata = mdv.text("unavailable")

        try:
            parquet_file = pq.ParquetFile(local_filepath)
            row_count = parquet_file.metadata.num_rows
            column_count = len(parquet_file.schema)

            # Read only first row group for preview
            preview_df = parquet_file.read_row_group(0).to_pandas().head(10)

            # Generate preview if data is available
            if not preview_df.empty:
                safe_preview_df = preview_df.astype(str)  # Convert all values to strings
                preview_metadata = mdv.md(safe_preview_df.to_markdown())

        except Exception as e:
            context.log.info(f"Could not read parquet metadata: {e}")
            # Fallback to basic file info
            row_count = 0
            column_count = 0
            preview_metadata = mdv.text("Preview unavailable")  # Default value

        return Output(
            value=local_filepath,
            metadata={
                "file_path": mdv.text(local_filepath),
                "file_size_mb": mdv.float(file_size_mb),
                "row_count": mdv.int(row_count) if row_count > 0 else mdv.text("Unknown"),
                "column_count": mdv.int(column_count) if column_count > 0 else mdv.text("Unknown"),
                "download_timestamp": mdv.text(timestamp),
                "preview": preview_metadata,
            },
        )

    except Exception as e:
        context.log.error(f"Error downloading file: {str(e)}")
        raise


@asset(
    group_name="openfoodfacts_ingestion",
    description="Upload OpenFoodFacts parquet file to GCS",
    compute_kind="gcs",
)
def upload_to_gcs(
    context: AssetExecutionContext,
    gcs: GCSResource,
    download_openfoodfacts_file: str,
) -> Output[Dict[str, Any]]:
    """
    Upload the downloaded parquet file to Google Cloud Storage.
    Returns metadata about the upload.
    """
    local_filepath = download_openfoodfacts_file
    filename = os.path.basename(local_filepath)
    gcs_path = f"{config.gcs.destination_prefix}/{filename}"

    context.log.info(f"Uploading {local_filepath} to gs://{config.gcs.bucket_name}/{gcs_path}")

    # Verify credentials at start of asset
    creds_path = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS")
    if not creds_path:
        raise ValueError("GOOGLE_APPLICATION_CREDENTIALS environment variable not set")
    if not os.path.exists(creds_path):
        raise ValueError(f"GCP credentials not found at: {creds_path}")

    context.log.info(f"Using credentials from: {creds_path}")

    try:
        # Get bucket and upload
        bucket = gcs.get_bucket()
        blob = bucket.blob(gcs_path)

        # Upload the file
        blob.upload_from_filename(local_filepath)

        context.log.info(f"Upload complete: gs://{config.gcs.bucket_name}/{gcs_path}")

        # Get blob metadata
        blob.reload()
        file_size_mb = blob.size / (1024**2)
        gcs_uri = f"gs://{config.gcs.bucket_name}/{gcs_path}"

        # Clean up local file
        os.remove(local_filepath)
        context.log.info(f"Cleaned up local file: {local_filepath}")

        # Return metadata
        metadata_dict = {
            "gcs_bucket": config.gcs.bucket_name,
            "gcs_path": gcs_path,
            "gcs_uri": gcs_uri,
            "filename": filename,
            "upload_timestamp": datetime.now().isoformat(),
            "file_size_bytes": blob.size,
        }

        return Output(
            value=metadata_dict,
            metadata={
                "gcs_uri": mdv.text(gcs_uri),
                "file_size_mb": mdv.float(file_size_mb),
                "content_type": mdv.text(blob.content_type or "unknown"),
                "created": mdv.text(str(blob.time_created)),
            },
        )

    except Exception as e:
        context.log.error(f"Error uploading to GCS: {str(e)}")
        raise


@asset(
    group_name="openfoodfacts_ingestion",
    description="Load OpenFoodFacts data to BigQuery",
    compute_kind="bigquery",
)
def load_to_bigquery(
    context: AssetExecutionContext,
    bigquery: BigQueryResource,
    upload_to_gcs: Dict[str, Any],
) -> Output[Dict[str, Any]]:
    """
    Load the parquet file from GCS to BigQuery.
    Creates or replaces the raw table.
    """
    gcs_uri = upload_to_gcs["gcs_uri"]
    table_id = f"{config.bigquery.project_id}.{config.bigquery.dataset}.openfoodfacts_raw"

    context.log.info(f"Loading data from {gcs_uri} to {table_id}")

    try:
        client = bigquery.get_client()

        # Ensure dataset exists
        dataset_id = f"{config.bigquery.project_id}.{config.bigquery.dataset}"
        try:
            client.get_dataset(dataset_id)
            context.log.info(f"Dataset {config.bigquery.dataset} already exists")
        except Exception:
            # Create dataset
            dataset = bq.Dataset(dataset_id)
            dataset.location = "US"
            client.create_dataset(dataset, exists_ok=True)
            context.log.info(f"Created dataset {config.bigquery.dataset}")

        # Configure load job
        job_config = bq.LoadJobConfig(
            source_format=bq.SourceFormat.PARQUET,
            write_disposition=bq.WriteDisposition.WRITE_TRUNCATE,
            autodetect=True,
        )

        # Start load job
        load_job = client.load_table_from_uri(gcs_uri, table_id, job_config=job_config)

        context.log.info(f"Started BigQuery load job: {load_job.job_id}")

        # Wait for job to complete
        load_job.result()

        # Get table info
        table = client.get_table(table_id)
        row_count = table.num_rows
        size_mb = table.num_bytes / (1024**2)

        context.log.info(f"Load complete. Rows: {row_count}, Size: {size_mb:.2f} MB")

        result = {
            "table_id": table_id,
            "row_count": row_count,
            "size_bytes": table.num_bytes,
            "job_id": load_job.job_id,
            "loaded_at": datetime.now().isoformat(),
        }

        return Output(
            value=result,
            metadata={
                "table_id": mdv.text(table_id),
                "row_count": mdv.int(row_count),
                "size_mb": mdv.float(size_mb),
                "schema_fields": mdv.int(len(table.schema)),
            },
        )

    except Exception as e:
        context.log.error(f"Error loading to BigQuery: {str(e)}")
        raise
