import re
import unittest
from datetime import date
from decimal import Decimal
from pathlib import Path

import duckdb
import yaml
from jinja2 import Environment, StrictUndefined

PROJECT_ROOT = Path(__file__).resolve().parents[1]
MODEL = re.compile(
    r"^DEFINE DYNAMIC TABLE ([\w.]+)\s+(.*?)^AS\s+(SELECT\b.*?);",
    re.DOTALL | re.MULTILINE,
)


class OrdersModelsTest(unittest.TestCase):
    def test_customer_order_grain_and_monthly_segment_totals(self):
        manifest = yaml.safe_load((PROJECT_ROOT / "manifest.yml").read_text())
        templating = manifest["templating"]
        templates = Environment(undefined=StrictUndefined)
        for target, config in templating["configurations"].items():
            with self.subTest(target=target), duckdb.connect() as db:
                variables = templating["defaults"] | config
                db.execute("ATTACH ':memory:' AS DCM_ORDERS")
                for schema in ("RAW", config["staging_schema"], config["core_schema"], config["mart_schema"]):
                    db.execute(f"CREATE SCHEMA DCM_ORDERS.{schema}")

                db.execute("""
                    CREATE TABLE DCM_ORDERS.RAW.TPCH_ORDERS AS
                    SELECT * FROM (VALUES
                        (1, 10, DATE '1995-01-05', ' O ', 25.00),
                        (2, 10, DATE '1995-01-17', 'F', 15.50),
                        (3, 20, DATE '1995-01-18', 'F', 100.25),
                        (4, 10, DATE '1995-02-01', 'P', 9.25)
                    ) AS source(O_ORDERKEY, O_CUSTKEY, O_ORDERDATE, O_ORDERSTATUS, O_TOTALPRICE);

                    CREATE TABLE DCM_ORDERS.RAW.TPCH_CUSTOMERS AS
                    SELECT * FROM (VALUES (10, ' Customer A ', ' BUILDING '), (20, 'Customer B', 'MACHINERY'))
                    AS source(C_CUSTKEY, C_NAME, C_MKTSEGMENT);
                """)

                for filename in ("staging.sql", "dimensional.sql", "mart.sql"):
                    source = (PROJECT_ROOT / "sources" / "definitions" / filename).read_text()
                    rendered = templates.from_string(source).render(variables)
                    models = MODEL.findall(rendered)
                    self.assertTrue(models, filename)
                    for name, options, select in models:
                        self.assertIn("REFRESH_MODE = INCREMENTAL", options)
                        lag = "'1 hour'" if ".MART_" in name else "DOWNSTREAM"
                        self.assertIn(f"TARGET_LAG = {lag}", options)
                        db.execute(f"CREATE VIEW {name} AS {select}")

                core = "DCM_ORDERS." + config["core_schema"]
                mart = "DCM_ORDERS." + config["mart_schema"]
                self.assertEqual(db.execute(f"""
                    SELECT ORDER_ID, CUSTOMER_ID, ORDER_STATUS FROM {core}.FCT_ORDERS ORDER BY ORDER_ID
                """).fetchall(), [(1, 10, "O"), (2, 10, "F"), (3, 20, "F"), (4, 10, "P")])
                self.assertEqual(db.execute(f"""
                    SELECT * FROM {core}.DIM_CUSTOMER ORDER BY CUSTOMER_ID
                """).fetchall(), [(10, "Customer A", "BUILDING"), (20, "Customer B", "MACHINERY")])
                self.assertEqual(db.execute(f"""
                    SELECT * FROM {mart}.MART_MONTHLY_SEGMENT_ORDERS ORDER BY ORDER_MONTH, MARKET_SEGMENT
                """).fetchall(), [
                    (date(1995, 1, 1), "BUILDING", 2, Decimal("40.50")),
                    (date(1995, 1, 1), "MACHINERY", 1, Decimal("100.25")),
                    (date(1995, 2, 1), "BUILDING", 1, Decimal("9.25")),
                ])


if __name__ == "__main__":
    unittest.main()
