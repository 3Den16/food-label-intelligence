"""GCP resource definitions for Dagster."""

from dagster import ConfigurableResource
from google.cloud import bigquery, storage
from pydantic import Field


class GCSResource(ConfigurableResource):
    """Resource for Google Cloud Storage operations."""

    bucket_name: str = Field(description="GCS bucket name")
    credentials_path: str = Field(default="", description="Path to GCP credentials JSON file")

    def get_client(self) -> storage.Client:
        """Get GCS storage client."""
        if self.credentials_path:
            return storage.Client.from_service_account_json(self.credentials_path)
        return storage.Client()

    def get_bucket(self) -> storage.Bucket:
        """Get GCS bucket."""
        client = self.get_client()
        return client.bucket(self.bucket_name)


class BigQueryResource(ConfigurableResource):
    """Resource for BigQuery operations."""

    project_id: str = Field(description="GCP project ID")
    dataset: str = Field(description="BigQuery dataset name")
    credentials_path: str = Field(default="", description="Path to GCP credentials JSON file")

    def get_client(self) -> bigquery.Client:
        """Get BigQuery client."""
        if self.credentials_path:
            return bigquery.Client.from_service_account_json(self.credentials_path)
        return bigquery.Client(project=self.project_id)


# Create resource instances
gcs_resource = GCSResource
bigquery_resource = BigQueryResource
