"""Dagster resources for GCP integration."""

from .gcp import bigquery_resource, gcs_resource

__all__ = ["gcs_resource", "bigquery_resource"]
