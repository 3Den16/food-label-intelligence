"""Main Dagster definitions file."""

from dagster import Definitions

from orchestration.assets import download_openfoodfacts_file, load_to_bigquery, upload_to_gcs
from orchestration.config import config
from orchestration.resources.gcp import BigQueryResource, GCSResource
from orchestration.schedules import weekly_ingestion_schedule

# Define all resources
resources = {
    "gcs": GCSResource(
        bucket_name=config.gcs.bucket_name,
        credentials_path=config.gcs.credentials_path or "",
    ),
    "bigquery": BigQueryResource(
        project_id=config.bigquery.project_id,
        dataset=config.bigquery.dataset,
        credentials_path=config.gcs.credentials_path or "",
    ),
}


# Main definitions
defs = Definitions(
    assets=[download_openfoodfacts_file, upload_to_gcs, load_to_bigquery],
    schedules=[weekly_ingestion_schedule],
    resources=resources,
)


def main():
    """Entry point for the pipeline."""
    pass


if __name__ == "__main__":
    main()
