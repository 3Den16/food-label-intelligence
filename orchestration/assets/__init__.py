"""Asset definitions for the pipeline."""

from .openfoodfacts import download_openfoodfacts_file, load_to_bigquery, upload_to_gcs

__all__ = [
    "download_openfoodfacts_file",
    "upload_to_gcs",
    "load_to_bigquery",
]
