"""Read-only Airflow run history for failure diagnosis."""

import json
import logging
import os
import ssl
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen

DEFAULT_API_URL = "http://airflow-apiserver:8080"
logger = logging.getLogger(__name__)
ALLOWED_DAGS = {
    "data_integrity",
    "dashboard_dag_daily",
    "dashboard_dag_backfill",
    "dashboard_dag_reload",
    "failure_summary",
}


def configured():
    return bool(
        os.getenv("_AIRFLOW_WWW_USER_USERNAME")
        and os.getenv("_AIRFLOW_WWW_USER_PASSWORD")
    )


def _request(path, token=None, payload=None, params=None):
    base = os.getenv("AIRFLOW_API_URL", DEFAULT_API_URL).rstrip("/")
    url = base + path + ("?" + urlencode(params) if params else "")
    headers = {"Accept": "application/json"}
    data = None
    if payload is not None:
        data = json.dumps(payload).encode()
        headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = "Bearer " + token
    ca_file = os.getenv("AIRFLOW_API_CA_FILE")
    context = ssl.create_default_context(cafile=ca_file) if ca_file else None
    with urlopen(
        Request(url, data=data, headers=headers), timeout=10, context=context
    ) as response:
        return json.load(response)


def run_history(arguments):
    dag_id = arguments.get("dag_id")
    if not isinstance(dag_id, str) or dag_id not in ALLOWED_DAGS:
        return {"error": "DAG is not approved for diagnostics."}
    if not configured():
        return {"error": "Airflow API credentials are not configured."}
    run_id = arguments.get("run_id")
    if run_id is not None and (
        not isinstance(run_id, str) or not 1 <= len(run_id) <= 250
    ):
        return {"error": "Invalid run ID."}
    try:
        auth = _request(
            "/auth/token",
            payload={
                "username": os.environ["_AIRFLOW_WWW_USER_USERNAME"],
                "password": os.environ["_AIRFLOW_WWW_USER_PASSWORD"],
            },
        )
        base = "/api/v2/dags/" + quote(dag_id, safe="") + "/dagRuns"
        if run_id:
            result = _request(
                base + "/" + quote(run_id, safe="") + "/taskInstances",
                token=auth["access_token"],
                params={"limit": 100},
            )
            fields = (
                "task_id",
                "state",
                "try_number",
                "start_date",
                "end_date",
                "map_index",
            )
            return {
                "task_instances": [
                    {k: row.get(k) for k in fields} for row in result["task_instances"]
                ],
                "total_entries": result.get("total_entries"),
            }
        result = _request(
            base,
            token=auth["access_token"],
            params={"limit": 5, "order_by": "-start_date"},
        )
        fields = ("dag_run_id", "state", "logical_date", "start_date", "end_date")
        return {
            "dag_runs": [{k: row.get(k) for k in fields} for row in result["dag_runs"]]
        }
    except (HTTPError, URLError, TimeoutError, KeyError, ValueError, OSError) as exc:
        logger.warning(
            "Airflow API request failed: %s%s",
            type(exc).__name__,
            f" (HTTP {exc.code})" if isinstance(exc, HTTPError) else "",
        )
        return {
            "error": "Airflow run history unavailable; check API credentials and connectivity."
        }
