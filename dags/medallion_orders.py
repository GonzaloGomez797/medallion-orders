"""DAG de snapshots diarios con puertas de calidad antes de publicar Gold."""

import hashlib
import logging
import os
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.sdk import dag, get_current_context, task

from medallion import DESTINATION, SOURCE, ingest, publish, transform, validate


@dag(
    dag_id="medallion_orders",
    schedule="@daily",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=15)},
    tags=["etl", "duckdb", "medallion"],
)
def orders_pipeline():
    @task
    def ingest_bronze() -> dict[str, str]:
        context = get_current_context()
        source = Path(os.environ.get("MEDALLION_SOURCE", str(SOURCE))).resolve()
        output = Path(os.environ.get("MEDALLION_OUTPUT", str(DESTINATION))).resolve()
        if source == output:
            raise ValueError("La fuente y el destino deben ser archivos distintos.")
        output.parent.mkdir(parents=True, exist_ok=True)
        run_key = hashlib.sha256(context["run_id"].encode()).hexdigest()
        stage = output.with_name(f".{output.name}.{run_key}.staging")
        ingest(source, stage)
        return {"stage": str(stage), "output": str(output)}

    @task
    def build_silver(paths: dict[str, str]) -> None:
        transform(Path(paths["stage"]), "silver")

    @task
    def build_gold(paths: dict[str, str]) -> None:
        transform(Path(paths["stage"]), "gold")

    @task
    def validate_quality(paths: dict[str, str]) -> dict:
        report = validate(Path(paths["stage"]))
        logging.getLogger(__name__).info("Control de calidad: %s", report)
        return report

    @task
    def publish_snapshot(paths: dict[str, str], report: dict) -> None:
        publish(Path(paths["stage"]), Path(paths["output"]), report)

    paths = ingest_bronze()
    silver = build_silver(paths)
    gold = build_gold(paths)
    quality = validate_quality(paths)
    silver >> gold >> quality
    publish_snapshot(paths, quality)


orders_pipeline()
