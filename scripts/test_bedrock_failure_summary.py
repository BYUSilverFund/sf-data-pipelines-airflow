"""Run one live Bedrock summary using the same code as the Airflow DAG."""

import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env", override=True)
if not os.getenv("AIRFLOW_API_URL"):
    os.environ["AIRFLOW_API_URL"] = "https://localhost"
    local_cert = ROOT / "certbot/conf/live/airflow.silverfund.byu.edu/fullchain.pem"
    if local_cert.is_file():
        os.environ.setdefault("AIRFLOW_API_CA_FILE", str(local_cert))
sys.path.insert(0, str(ROOT / "dags"))

from bedrock_failure_summary import summarize_alerts  # noqa: E402


if __name__ == "__main__":
    logging.basicConfig(level=logging.WARNING, format="%(message)s")
    logging.getLogger("bedrock_failure_summary").setLevel(logging.INFO)
    timestamp = datetime(2026, 12, 31, 21, 9, 4, tzinfo=timezone.utc).timestamp()
    alerts = [
        {
            "ts": f"{timestamp:.6f}",
            "text": (
                "AIRFLOW TASK FAILURE :x:\n"
                "Time: 2026-12-31 02:09:04 PM MST\n"
                "DAG: data_integrity\n"
                "Run ID: manual__integrity_summary_retest_20261231\n"
                "Task: all_fund_returns_math\n"
                "Attempt: 1\n"
                "Error: ValueError('Found 1 rows in all_fund_returns where daily return "
                "does not match delta_nav cashflow calculation!')"
            ),
        },
        {
            "ts": f"{datetime(2026, 12, 29, 16, 29, 38, tzinfo=timezone.utc).timestamp():.6f}",
            "text": (
                "Airflow Task Failed\n"
                "Time: 2026-12-29 09:29:38 MST\n"
                "DAG: data_integrity\n"
                "Run ID: scheduled__2026-12-29T10:30:00+00:00\n"
                "Task: date_sync_across_tables\n"
                "Attempt: 1\n"
                "Error: ValueError('Data integrity failed: 4 stale table(s), "
                "0 future-dated table(s). Details: positions: max_date=2026-12-24, "
                "expected = latest calendar date 2026-12-28 (POSITIONS_STALE); "
                "holding_returns: max_date=2026-12-24, expected = latest calendar date "
                "2026-12-28 (HOLDING_RETURNS_STALE); fund_returns: max_date=2026-12-24, "
                "expected = latest calendar date 2026-12-28 (FUND_RETURNS_STALE); "
                "all_fund_returns: max_date=2026-12-24, expected = latest calendar "
                "date 2026-12-28 (ALL_FUND_RETURNS_STALE)')"
            ),
        },
    ]
    print(summarize_alerts(alerts, compact=False))
