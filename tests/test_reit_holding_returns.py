"""Execute the real SQL with synthetic data in a disposable local PostgreSQL DB.

Requires SF_TEST_POSTGRES_DSN; see docs/reit-holding-returns.md. No Airflow,
application configuration, AWS credentials, or production data are imported.
"""

import os
import unittest
from datetime import date
from decimal import Decimal
from pathlib import Path

import jinja2
import psycopg2
from psycopg2.extensions import parse_dsn


SQL_DIR = Path(__file__).resolve().parents[1] / "dags" / "sql"
DSN = os.environ.get("SF_TEST_POSTGRES_DSN")


@unittest.skipUnless(DSN, "Set SF_TEST_POSTGRES_DSN to a disposable local database")
class ReitHoldingReturnsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        params = parse_dsn(DSN)
        if (
            params.get("host") not in {"127.0.0.1", "localhost", "::1"}
            or params.get("dbname") != "sf_reit_test"
            or params.get("service")
            or params.get("hostaddr")
        ):
            raise ValueError("Tests require a local database named sf_reit_test")
        cls.connection = psycopg2.connect(DSN, connect_timeout=5)
        cls.connection.set_session(autocommit=False)

    @classmethod
    def tearDownClass(cls):
        cls.connection.close()

    def setUp(self):
        self.cursor = self.connection.cursor()
        self.addCleanup(self.cursor.close)
        self.addCleanup(self.connection.rollback)
        for table in (
            "positions",
            "trades",
            "dividends",
            "calendar",
            "holding_returns",
            "delta_nav",
            "fund_returns",
            "all_fund_returns",
            "benchmark",
        ):
            # Every table is temporary and shadows any persistent table.
            ddl = (SQL_DIR / f"{table}_create.sql").read_text()
            self.cursor.execute(ddl.replace("CREATE TABLE", "CREATE TEMP TABLE"))
        self.cursor.execute(
            "INSERT INTO calendar VALUES ('2026-11-06'), ('2026-11-09'), "
            "('2026-11-10'), ('2026-11-11'), ('2026-11-12')"
        )

    def position(self, day, ticker, category, shares, price, account="grad"):
        self.cursor.execute(
            "INSERT INTO positions (report_date, client_account_id, asset_class, "
            "sub_category, symbol, quantity, mark_price, fx_rate_to_base) "
            "VALUES (%s, %s, 'STK', %s, %s, %s, %s, 1)",
            (day, account, category, ticker, shares, price),
        )

    def trade(self, day, ticker, category, shares, price):
        self.cursor.execute(
            "INSERT INTO trades (report_date, client_account_id, sub_category, "
            "symbol, trade_id, quantity, trade_price) "
            "VALUES (%s, 'grad', %s, %s, 'fixture', %s, %s)",
            (day, category, ticker, shares, price),
        )

    def dividend(self, ticker, category):
        self.cursor.execute(
            "INSERT INTO dividends (report_date, client_account_id, sub_category, "
            "symbol, action_id, net_amount, gross_rate) "
            "VALUES ('2026-11-11', 'grad', %s, %s, 'fixture', 10, 1)",
            (category, ticker),
        )

    def lifecycle(self, ticker="PSA", category="REIT"):
        # Purchase, add, partial sale with dividend, then complete liquidation
        # without a closing position row. Keep another holding on exit day.
        for day, shares, price, traded, trade_price in (
            ("2026-11-09", 10, 110, 10, 100),
            ("2026-11-10", 15, 121, 5, 120),
            ("2026-11-11", 10, 132, -5, 130),
            ("2026-11-12", None, None, -10, 140),
        ):
            if shares is not None:
                self.position(day, ticker, category, shares, price)
            self.trade(day, ticker, category, traded, trade_price)
        self.dividend(ticker, category)

    def materialize(self, start="2026-11-06", end="2026-11-12", before=False):
        source = (SQL_DIR / "holding_returns_materialize.sql").read_text()
        if before:
            source = source.replace(", 'REIT'", "")
        self.cursor.execute(
            jinja2.Template(source).render(start_date=start, end_date=end)
        )

    def rows(self, ticker=None):
        self.cursor.execute(
            "SELECT date, client_account_id, ticker, shares, shares_traded, "
            "price, return, dividends, dividends_per_share, weight, value "
            "FROM holding_returns WHERE (%s IS NULL OR ticker = %s) "
            "ORDER BY date, client_account_id, ticker",
            (ticker, ticker),
        )
        return self.cursor.fetchall()

    def assertNumericEqual(self, actual, expected):
        self.assertLess(abs(actual - Decimal(expected)), Decimal("1e-15"))

    def test_reit_purchase_add_partial_sale_dividend_and_exit(self):
        self.lifecycle()
        for day in ("2026-11-09", "2026-11-10", "2026-11-11", "2026-11-12"):
            self.position(day, "IWV", "ETF", 10, 100)
        self.materialize()
        rows = self.rows("PSA")
        self.assertEqual(len(rows), 4)
        self.assertEqual([r[3] for r in rows], [10, 15, 10, 10])
        self.assertEqual([r[4] for r in rows], [10, 5, -5, -10])
        self.assertNumericEqual(rows[0][6], "0.1")
        self.assertNumericEqual(rows[1][6], "0.1")
        self.assertNumericEqual(rows[2][6], Decimal(1990) / 1815 - 1)
        self.assertEqual(rows[2][7:9], (10, 1))
        self.assertNumericEqual(rows[3][6], Decimal(140) / 132 - 1)
        self.assertEqual(rows[3][9], 0)  # Existing liquidation-row convention.

    def test_before_after_preserves_non_reit_returns_and_reweights_portfolio(self):
        self.position("2026-11-09", "PSA", "REIT", 123, 323)
        self.position("2026-11-10", "PSA", "REIT", 123, 324)
        for category in ("ETF", "COMMON", "ADR", "GDR", "OPT", "BOND"):
            self.position("2026-11-09", category, category, 10, 100)
            self.position("2026-11-10", category, category, 10, 110)
        self.materialize(before=True)
        before = self.rows()
        self.assertEqual({r[2] for r in before}, {"ETF", "COMMON", "ADR", "GDR"})
        self.materialize()
        after = self.rows()
        self.assertIn("PSA", {r[2] for r in after})
        self.assertFalse({"OPT", "BOND"} & {r[2] for r in after})
        old = {r[:3]: r for r in before}
        for row in after:
            if row[:3] in old:
                prior = old[row[:3]]
                self.assertEqual(row[:9], prior[:9])
                self.assertEqual(row[10], prior[10])
                self.assertLess(row[9], prior[9])
        for day in {r[0] for r in after}:
            self.assertNumericEqual(sum(r[9] for r in after if r[0] == day), 1)

    def test_reit_and_common_follow_identical_return_math(self):
        self.lifecycle()
        self.lifecycle("CONTROL", "COMMON")
        for day in ("2026-11-09", "2026-11-10", "2026-11-11", "2026-11-12"):
            self.position(day, "IWV", "ETF", 10, 100)
        self.materialize()
        for reit, common in zip(self.rows("PSA"), self.rows("CONTROL"), strict=True):
            self.assertEqual(reit[:2] + reit[3:], common[:2] + common[3:])

    def test_backfill_requires_seed_and_updates_other_holding_weights(self):
        self.position("2026-11-09", "PSA", "REIT", 123, 323)
        self.position("2026-11-10", "PSA", "REIT", 123, 324)
        self.position("2026-11-09", "IWV", "ETF", 10, 100)
        self.position("2026-11-10", "IWV", "ETF", 10, 100)
        self.materialize(start="2026-11-09", end="2026-11-10")
        self.assertEqual({r[0] for r in self.rows()}, {date(2026, 11, 10)})
        self.assertNumericEqual(self.rows("PSA")[0][6], Decimal(324) / 323 - 1)
        self.assertNumericEqual(sum(r[9] for r in self.rows()), 1)

    def test_rerun_is_idempotent(self):
        self.position("2026-11-09", "PSA", "REIT", 123, 323)
        self.position("2026-11-10", "PSA", "REIT", 123, 324)
        self.materialize()
        first = self.rows()
        self.materialize()
        self.assertEqual(self.rows(), first)

    def test_short_reit_uses_existing_fx_and_short_return_conventions(self):
        for ticker, category in (("PSA", "REIT"), ("CONTROL", "COMMON")):
            self.position("2026-11-09", ticker, category, -10, 100)
            self.position("2026-11-10", ticker, category, -10, 110)
        self.position("2026-11-09", "IWV", "ETF", 100, 100)
        self.position("2026-11-10", "IWV", "ETF", 100, 100)
        self.cursor.execute(
            "UPDATE positions SET fx_rate_to_base = 1.2 "
            "WHERE report_date = '2026-11-10' AND symbol != 'IWV'"
        )
        self.materialize()
        reit = self.rows("PSA")[-1]
        common = self.rows("CONTROL")[-1]
        self.assertEqual(reit[3:], common[3:])
        self.assertNumericEqual(reit[6], "-0.32")

    def test_other_account_is_not_reweighted(self):
        self.position("2026-11-09", "PSA", "REIT", 123, 323)
        self.position("2026-11-10", "PSA", "REIT", 123, 324)
        self.position("2026-11-09", "IWV", "ETF", 10, 100, account="other")
        self.position("2026-11-10", "IWV", "ETF", 10, 100, account="other")
        self.materialize(before=True)
        before = self.rows("IWV")
        self.materialize()
        self.assertEqual(self.rows("IWV"), before)

    def test_nav_based_fund_returns_and_benchmark_remain_unchanged(self):
        self.cursor.execute(
            "INSERT INTO delta_nav VALUES "
            "('2026-11-09', 'grad', 1000, 1000, 0, 0), "
            "('2026-11-10', 'grad', 1000, 1100, 0, 10)"
        )
        self.cursor.execute(
            "INSERT INTO benchmark (date, ticker, adjusted_close, return) "
            "VALUES ('2026-11-10', 'IWV', 110, 0.1)"
        )
        for table in ("fund_returns", "all_fund_returns"):
            self.cursor.execute(
                jinja2.Template(
                    (SQL_DIR / f"{table}_materialize.sql").read_text()
                ).render(start_date="2026-11-09", end_date="2026-11-10")
            )
        tables = ("fund_returns", "all_fund_returns", "benchmark")
        before = {}
        for table in tables:
            self.cursor.execute(f"SELECT * FROM {table} ORDER BY date")
            before[table] = self.cursor.fetchall()
        self.position("2026-11-09", "PSA", "REIT", 123, 323)
        self.position("2026-11-10", "PSA", "REIT", 123, 324)
        self.materialize()
        for table in tables:
            self.cursor.execute(f"SELECT * FROM {table} ORDER BY date")
            self.assertEqual(self.cursor.fetchall(), before[table])
        self.assertEqual(before["fund_returns"][-1][3], Decimal("0.1"))
        self.assertEqual(before["all_fund_returns"][-1][2], Decimal("0.1"))


if __name__ == "__main__":
    unittest.main()
