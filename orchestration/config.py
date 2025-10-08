# orchestration/config.py
"""Configuration management for the pipeline."""

import os
from typing import Optional

from dotenv import load_dotenv
from pydantic import BaseModel, Field

# Load environment variables
load_dotenv()


class GCSConfig(BaseModel):
    """Google Cloud Storage configuration."""

    bucket_name: str = Field(
        default_factory=lambda: os.getenv("GCS_BUCKET_NAME", "openfoodfacts-data")
    )
    destination_prefix: str = Field(
        default_factory=lambda: os.getenv("GCS_DESTINATION_PREFIX", "openfoodfacts/raw")
    )
    credentials_path: Optional[str] = Field(
        default_factory=lambda: os.getenv("GOOGLE_APPLICATION_CREDENTIALS")
    )


class BigQueryConfig(BaseModel):
    """BigQuery configuration."""

    project_id: str = Field(default_factory=lambda: os.getenv("BIGQUERY_PROJECT_ID", ""))
    dataset: str = Field(default_factory=lambda: os.getenv("BIGQUERY_DATASET", "food_intelligence"))


class PipelineConfig(BaseModel):
    """Main pipeline configuration."""

    openfoodfacts_url: str = Field(
        default="https://huggingface.co/datasets/openfoodfacts/product-database/resolve/main/food.parquet?download=true"  # noqa: E501
    )
    local_temp_dir: str = Field(
        default_factory=lambda: os.getenv("LOCAL_TEMP_DIR", "/tmp/openfoodfacts")
    )
    download_timeout: int = Field(default=3600)  # 1 hour
    chunk_size: int = Field(default=8192)  # 8KB chunks

    gcs: GCSConfig = Field(default_factory=GCSConfig)
    bigquery: BigQueryConfig = Field(default_factory=BigQueryConfig)


# Global config instance
config = PipelineConfig()
