"""Run the pipeline once from the terminal, without Airflow."""

from ingestion.logging_setup import configure_logging
from ingestion.pipeline import run_pipeline

if __name__ == "__main__":
    configure_logging()
    print(run_pipeline())
