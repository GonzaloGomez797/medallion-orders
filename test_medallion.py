import unittest
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

from medallion import SOURCE, ingest, publish, run, transform, validate


class MedallionTest(unittest.TestCase):
    def setUp(self):
        work = TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name)
        self.output = self.root / "orders.duckdb"

    def test_layers_reconcile_and_replay_is_idempotent(self):
        original = run(SOURCE, self.output)
        self.assertEqual(original, run(SOURCE, self.output))
        self.assertEqual(original["source_sha256"], sha256(SOURCE.read_bytes()).hexdigest())
        self.assertEqual(original["bronze_rows"], 13)
        self.assertEqual(original["silver_orders"], 10)
        self.assertEqual(original["invalid_rows"], 2)
        self.assertEqual(original["superseded_rows"], 1)
        self.assertEqual(original["contract_version"], 2)
        with duckdb.connect(str(self.output), read_only=True) as db:
            self.assertEqual(
                db.execute("SELECT channel, amount_pen FROM silver.orders WHERE order_id=1001").fetchone(),
                ("web", Decimal("120.00")),
            )
            self.assertEqual(
                db.execute(
                    """
                    SELECT delivered_orders, delivered_revenue_pen FROM gold.daily_sales
                    WHERE order_date = DATE '2025-02-01' AND channel = 'web'
                    """
                ).fetchone(),
                (2, Decimal("200.00")),
            )

    def test_failed_quality_gate_preserves_published_snapshot(self):
        run(SOURCE, self.output)
        before = sha256(self.output.read_bytes()).digest()
        broken = self.root / "broken.csv"
        lines = SOURCE.read_text(encoding="utf-8").splitlines()
        broken.write_text("\n".join([lines[0], lines[2], lines[-2], lines[-1]]) + "\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "Tasa de filas inválidas"):
            run(broken, self.output)
        self.assertEqual(sha256(self.output.read_bytes()).digest(), before)

    def test_gold_average_handles_rounding_and_days_without_deliveries(self):
        run(SOURCE, self.output)
        with duckdb.connect(str(self.output), read_only=True) as db:
            rows = db.execute(
                """
                SELECT order_date, channel, average_delivered_order_value_pen
                FROM gold.daily_sales ORDER BY order_date, channel
                """
            ).fetchall()
        self.assertEqual([row[2] for row in rows], [
            Decimal("75.50"), Decimal("100.00"), Decimal("15.01"),
            Decimal("50.00"), Decimal("24.99"), None,
        ])

    def test_a_wrong_average_fails_the_quality_gate(self):
        staging = self.root / "staging.duckdb"
        ingest(SOURCE, staging)
        transform(staging, "silver")
        transform(staging, "gold")
        with duckdb.connect(str(staging)) as db:
            db.execute(
                """
                UPDATE gold.daily_sales SET average_delivered_order_value_pen = 9.99
                WHERE order_date = DATE '2025-02-01' AND channel = 'web'
                """
            )
        with self.assertRaisesRegex(ValueError, "no concilian"):
            validate(staging)

    def test_contract_drift_aborts_publication(self):
        staging = self.root / "staging.duckdb"
        ingest(SOURCE, staging)
        transform(staging, "silver")
        transform(staging, "gold")
        with duckdb.connect(str(staging)) as db:
            db.execute("ALTER TABLE gold.daily_sales DROP COLUMN delivered_orders")
        with self.assertRaisesRegex(ValueError, "no coincide con el contrato"):
            validate(staging)
        self.assertFalse(self.output.exists())

    def test_can_retry_the_publish_task_after_the_file_move(self):
        staging = self.root / "staging.duckdb"
        ingest(SOURCE, staging)
        transform(staging, "silver")
        transform(staging, "gold")
        report = validate(staging)
        publish(staging, self.output, report)
        publish(staging, self.output, report)
        other_batch = dict(report, source_sha256="different")
        with self.assertRaisesRegex(ValueError, "no corresponde al lote"):
            publish(staging, self.output, other_batch)


if __name__ == "__main__":
    unittest.main()
