"""Construye y publica una instantánea DuckDB a partir de un CSV de pedidos."""

import argparse
import hashlib
import json
import logging
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb


ROOT = Path(__file__).resolve().parent
SOURCE = ROOT / "data" / "orders.csv"
DESTINATION = ROOT / ".data" / "orders.duckdb"
INPUT_COLUMNS = ["order_id", "ordered_on", "updated_at", "channel", "status", "amount_pen"]
MAX_INVALID_RATE = 0.25
LOG = logging.getLogger(__name__)


def ingest(source: Path, staging: Path) -> None:
    source_content = source.read_bytes()
    source_digest = hashlib.sha256(source_content).hexdigest()
    with TemporaryDirectory(dir=staging.parent) as directory, duckdb.connect(str(staging)) as db:
        snapshot = Path(directory) / "input.csv"
        snapshot.write_bytes(source_content)
        db.execute("CREATE SCHEMA IF NOT EXISTS bronze; CREATE SCHEMA IF NOT EXISTS ops")
        csv_relation = db.read_csv(str(snapshot), header=True, all_varchar=True, delimiter=",")
        if csv_relation.columns != INPUT_COLUMNS:
            raise ValueError("El CSV no coincide con el contrato de columnas de ingesta.")
        db.execute(
            """
            CREATE OR REPLACE TABLE bronze.orders_raw AS
            SELECT ordinality AS source_row, * EXCLUDE (ordinality)
            FROM read_csv(?, header=true, all_varchar=true, delim=',') WITH ORDINALITY
            """,
            [str(snapshot)],
        )
        db.execute("CREATE OR REPLACE TABLE ops.source AS SELECT ? AS source_sha256", [source_digest])


def transform(staging: Path, layer: str) -> None:
    if layer not in ("silver", "gold"):
        raise ValueError(f"Capa de transformación desconocida: {layer}")
    with duckdb.connect(str(staging)) as db:
        db.execute(f"CREATE SCHEMA IF NOT EXISTS {layer}")
        db.execute((ROOT / "sql" / f"{layer}.sql").read_text(encoding="utf-8"))


def validate(staging: Path) -> dict:
    contract = json.loads((ROOT / "contracts" / "daily_sales.json").read_text(encoding="utf-8"))
    with duckdb.connect(str(staging)) as db:
        columns = [(name, kind) for name, kind, *_ in db.execute("DESCRIBE gold.daily_sales").fetchall()]
        if columns != list(contract["columns"].items()):
            raise ValueError(f"El esquema de Gold no coincide con el contrato: {columns}")
        raw, accepted, rejected, duplicates = db.execute(
            """
            SELECT
                (SELECT COUNT(*) FROM bronze.orders_raw),
                (SELECT COUNT(*) FROM silver.orders),
                (SELECT COUNT(*) FROM silver.rejected_orders),
                (SELECT COUNT(*) FROM silver.rejected_orders WHERE reason = 'superseded_order')
            """
        ).fetchone()
        if raw == 0 or raw != accepted + rejected or accepted == 0:
            raise ValueError("El lote está vacío, no tiene pedidos válidos o no concilia entre Bronze y Silver.")
        invalid = rejected - duplicates
        if invalid / raw > MAX_INVALID_RATE:
            raise ValueError(f"Tasa de filas inválidas: {invalid}/{raw}. Límite: {MAX_INVALID_RATE:.0%}.")
        unique = db.execute("SELECT COUNT(DISTINCT order_id) FROM silver.orders").fetchone()[0]
        if unique != accepted:
            raise ValueError("Silver contiene identificadores de pedido duplicados.")
        if db.execute(
            "SELECT COUNT(*) FROM (SELECT 1 FROM gold.daily_sales GROUP BY order_date, channel HAVING COUNT(*) > 1)"
        ).fetchone()[0]:
            raise ValueError("Gold contiene más de una fila por día y canal.")
        mismatches = db.execute(
            """
            WITH expected AS (
                SELECT
                    ordered_on AS order_date,
                    channel,
                    COUNT(*) AS orders,
                    COUNT(*) FILTER (WHERE status = 'delivered') AS delivered_orders,
                    COALESCE(SUM(amount_pen) FILTER (WHERE status = 'delivered'), 0) AS revenue,
                    ROUND(SUM(amount_pen) FILTER (WHERE status = 'delivered')
                        / NULLIF(COUNT(*) FILTER (WHERE status = 'delivered'), 0), 2)::DECIMAL(18, 2)
                        AS average_order_value
                FROM silver.orders
                GROUP BY ALL
            )
            SELECT COUNT(*) FROM expected
            FULL OUTER JOIN gold.daily_sales AS gold USING (order_date, channel)
            WHERE expected.orders IS DISTINCT FROM gold.orders
               OR expected.delivered_orders IS DISTINCT FROM gold.delivered_orders
               OR expected.revenue IS DISTINCT FROM gold.delivered_revenue_pen
               OR expected.average_order_value IS DISTINCT FROM gold.average_delivered_order_value_pen
            """
        ).fetchone()[0]
        if mismatches:
            raise ValueError("Las ventas por día y canal no concilian entre Silver y Gold.")
        db.execute(
            """
            CREATE OR REPLACE TABLE ops.pipeline_audit AS
            SELECT source_sha256, ?::INTEGER AS contract_version, ?::BIGINT AS bronze_rows,
                   ?::BIGINT AS silver_orders, ?::BIGINT AS invalid_rows,
                   ?::BIGINT AS superseded_rows
            FROM ops.source
            """,
            [contract["version"], raw, accepted, invalid, duplicates],
        )
        source_digest = db.execute("SELECT source_sha256 FROM ops.source").fetchone()[0]
    return {
        "source_sha256": source_digest,
        "contract_version": contract["version"],
        "bronze_rows": raw,
        "silver_orders": accepted,
        "invalid_rows": invalid,
        "superseded_rows": duplicates,
    }


def publish(staging: Path, destination: Path, report: dict) -> None:
    candidate = staging if staging.is_file() else destination
    if not candidate.is_file():
        raise FileNotFoundError("Falta la instantánea validada.")
    with duckdb.connect(str(candidate), read_only=True) as db:
        audit = db.execute("SELECT source_sha256, contract_version FROM ops.pipeline_audit").fetchone()
    if audit != (report["source_sha256"], report["contract_version"]):
        raise ValueError("La instantánea disponible no corresponde al lote validado.")
    if candidate == staging:
        staging.replace(destination)
    LOG.info("Instantánea Gold disponible en %s", destination)


def run(source: Path, destination: Path) -> dict:
    if source.resolve() == destination.resolve():
        raise ValueError("La fuente CSV y el almacén deben ser archivos distintos.")
    destination.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=destination.parent) as directory:
        staging = Path(directory) / destination.name
        ingest(source, staging)
        transform(staging, "silver")
        transform(staging, "gold")
        report = validate(staging)
        publish(staging, destination, report)
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description="ETL medallion de pedidos")
    parser.add_argument("--source", type=Path, default=SOURCE)
    parser.add_argument("--output", type=Path, default=DESTINATION)
    arguments = parser.parse_args()
    try:
        print(json.dumps(run(arguments.source, arguments.output), indent=2))
    except (OSError, ValueError, duckdb.Error) as error:
        parser.exit(1, f"Error: {error}\n")


if __name__ == "__main__":
    main()
