"""Weekly schedule for OpenFoodFacts ingestion."""

from dagster import DefaultScheduleStatus, ScheduleDefinition, define_asset_job

from orchestration.assets import download_openfoodfacts_file, load_to_bigquery, upload_to_gcs

# Define the job
openfoodfacts_ingestion_job = define_asset_job(
    name="openfoodfacts_weekly_ingestion",
    selection=[download_openfoodfacts_file, upload_to_gcs, load_to_bigquery],
    description="Weekly ingestion of OpenFoodFacts data to GCS and BigQuery",
)


# Define the schedule (every Monday at 2 AM)
weekly_ingestion_schedule = ScheduleDefinition(
    job=openfoodfacts_ingestion_job,
    cron_schedule="0 2 * * 1",  # Every Monday at 2 AM
    default_status=DefaultScheduleStatus.RUNNING,
    description="Runs the OpenFoodFacts ingestion pipeline every Monday at 2 AM",
)
