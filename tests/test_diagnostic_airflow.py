import sys
from pathlib import Path
from unittest.mock import Mock

sys.path.insert(0, str(Path(__file__).parents[1] / "dags"))
import diagnostic_airflow
import bedrock_failure_summary


def test_run_history_only_returns_selected_fields(monkeypatch):
    monkeypatch.setenv("_AIRFLOW_WWW_USER_USERNAME", "reader")
    monkeypatch.setenv("_AIRFLOW_WWW_USER_PASSWORD", "secret")
    request = Mock(
        side_effect=[
            {"access_token": "token"},
            {
                "dag_runs": [
                    {
                        "dag_run_id": "run1",
                        "state": "failed",
                        "conf": {"secret": "hidden"},
                    }
                ]
            },
        ]
    )
    monkeypatch.setattr(diagnostic_airflow, "_request", request)
    result = diagnostic_airflow.run_history({"dag_id": "data_integrity"})
    assert result["dag_runs"][0]["state"] == "failed"
    assert "conf" not in result["dag_runs"][0]
    assert request.call_args.kwargs["params"]["limit"] == 5


def test_run_id_is_encoded_and_unapproved_dags_are_rejected(monkeypatch):
    monkeypatch.setenv("_AIRFLOW_WWW_USER_USERNAME", "reader")
    monkeypatch.setenv("_AIRFLOW_WWW_USER_PASSWORD", "secret")
    request = Mock(
        side_effect=[
            {"access_token": "token"},
            {"task_instances": [], "total_entries": 0},
        ]
    )
    monkeypatch.setattr(diagnostic_airflow, "_request", request)
    assert "error" in diagnostic_airflow.run_history({"dag_id": "../../connections"})
    request.assert_not_called()
    diagnostic_airflow.run_history(
        {"dag_id": "data_integrity", "run_id": "scheduled__2026-01-01T00:00:00+00:00"}
    )
    assert "%2B" in request.call_args.args[0]
    assert request.call_args.kwargs["params"]["limit"] == 100


def test_airflow_tool_available_without_database(monkeypatch):
    monkeypatch.setenv("_AIRFLOW_WWW_USER_USERNAME", "reader")
    monkeypatch.setenv("_AIRFLOW_WWW_USER_PASSWORD", "secret")
    tools = bedrock_failure_summary._tool_config([])["tools"]
    assert [tool["toolSpec"]["name"] for tool in tools] == ["inspect_airflow_runs"]
