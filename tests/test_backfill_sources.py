import datetime as dt
import fnmatch
import sys
import unittest
from pathlib import Path


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dags"))
from backfill_sources import select_backfill_sources


class FakeS3:
    def __init__(self, paths):
        self.paths = paths
        self.patterns = []

    def glob(self, pattern):
        self.patterns.append(pattern)
        pattern = pattern.removeprefix("s3://")
        return sorted(path for path in self.paths if fnmatch.fnmatchcase(path, pattern))

    def ls(self, path, detail=False):
        prefix = path.removeprefix("s3://").rstrip("/") + "/"
        return sorted(
            {
                prefix + p[len(prefix) :].split("/")[0]
                for p in self.paths
                if p.startswith(prefix)
            }
        )


class BackfillSourceTests(unittest.TestCase):
    def test_recent_window_selects_dates_and_preserves_unknown_names(self):
        paths = [
            "ibkr-flex-query-files/backfill-files/2026-12-23_2026-12-24/grad/x-positions.csv",
            "ibkr-flex-query-files/daily-files/2026-12-22/grad/x-positions.csv",
            "ibkr-flex-query-files/daily-files/2026-12-23/grad/x-positions.csv",
            "ibkr-flex-query-files/daily-files/2026-12-24/grad/x-positions.csv",
            "ibkr-flex-query-files/daily-files/2026-12-25/grad/x-positions.csv",
            "ibkr-flex-query-files/daily-files/unknown/grad/x-positions.csv",
            "ibkr-flex-query-files/history-files/grad/2024_positions_grad.csv",
            "ibkr-flex-query-files/history-files/grad/2026_positions_grad.csv",
            "ibkr-flex-query-files/history-files/grad/custom_positions.csv",
        ]
        backfill, daily, history = select_backfill_sources(
            FakeS3(paths), "positions", dt.date(2026, 12, 23), dt.date(2026, 12, 24)
        )
        self.assertEqual(backfill, [paths[0]])
        self.assertEqual(set(daily), {paths[2], paths[3], paths[5]})
        self.assertEqual(set(history), {paths[6], paths[7], paths[8]})

    def test_history_kept_for_all_query_kinds(self):
        for kind in ("delta_nav", "positions", "trades", "dividends"):
            with self.subTest(kind=kind):
                paths = [
                    f"ibkr-flex-query-files/history-files/grad/{year}_{kind}_grad.csv"
                    for year in (2022, 2023, 2024, 2025)
                ]
                _, _, history = select_backfill_sources(
                    FakeS3(paths), kind, dt.date(2023, 12, 31), dt.date(2024, 1, 2)
                )
                self.assertEqual(history, paths)


if __name__ == "__main__":
    unittest.main()
