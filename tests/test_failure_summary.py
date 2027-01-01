import importlib.util
import sys
import types
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock

import pytest


@pytest.fixture
def summary(monkeypatch):
    values = {}
    monkeypatch.syspath_prepend(str(Path(__file__).parents[1] / "dags"))

    class Variable:
        @staticmethod
        def get(key, default=None):
            return values.get(key, default)

        @staticmethod
        def set(key, value):
            values[key] = value

    airflow = types.ModuleType("airflow")
    sdk = types.ModuleType("airflow.sdk")
    sdk.Variable = Variable
    monkeypatch.setitem(sys.modules, "airflow", airflow)
    monkeypatch.setitem(sys.modules, "airflow.sdk", sdk)
    spec = importlib.util.spec_from_file_location(
        "failure_summary_test",
        Path(__file__).parents[1] / "dags" / "failure_summary.py",
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setenv("SLACK_BOT_TOKEN", "test-token")
    monkeypatch.setenv("SLACK_CHANNEL_ID", "test-channel")
    return module, values


@pytest.mark.parametrize(
    "message",
    [
        "Authorization: Bearer sample-secret-value",
        '{"Authorization": "Bearer sample-secret-value"}',
        "Authorization: Basic sample-secret-value",
    ],
)
def test_redact_authorization_credentials(summary, message):
    module, _ = summary
    result = module._redact(message)
    assert "sample-secret-value" not in result
    assert "[REDACTED]" in result


@pytest.mark.parametrize(
    "message",
    [
        "{'password': 'sample-secret-value'}",
        '{"password": "sample-secret-value with spaces"}',
        "{'api_key': 'sample-secret-value', 'status': 'failed'}",
        '{"USER_SECRET_ACCESS_KEY": "sample-secret-value"}',
        "access_token = 'sample-secret-value'",
        r'{"password": "sample-secret-value\"suffix"}',
        "password=sample-secret-value",
    ],
)
def test_redact_quoted_and_prefixed_secrets(summary, message):
    module, _ = summary
    result = module._redact(message)
    assert "sample-secret-value" not in result
    assert "[REDACTED]" in result


def test_summary_and_watermark(summary, monkeypatch):
    module, values = summary
    values[module.WATERMARK_KEY] = "100.000000"
    slack = Mock()
    slack.auth_test.return_value = {"user_id": "bot"}
    slack.conversations_history.side_effect = [
        {
            "messages": [
                {
                    "user": "bot",
                    "ts": "101.000000",
                    "text": "AIRFLOW TASK FAILURE :x:\nError: bad\nLog: https://example.test/log",
                }
            ]
        },
        {"messages": []},
    ]
    runtime = Mock()
    runtime.converse.return_value = {
        "output": {"message": {"content": [{"text": "Possible cause"}]}},
        "stopReason": "end_turn",
    }
    monkeypatch.setattr(module, "WebClient", lambda **kwargs: slack)
    monkeypatch.setattr(
        module.bedrock_failure_summary, "aws_client", lambda *args, **kwargs: runtime
    )
    module.summarize_failures(datetime.fromtimestamp(200, timezone.utc))
    assert values[module.WATERMARK_KEY] == "200.000000"
    assert "Possible cause" in slack.chat_postMessage.call_args.kwargs["text"]


def test_failure_keeps_initial_watermark(summary, monkeypatch):
    module, values = summary
    slack = Mock()
    slack.auth_test.return_value = {"user_id": "bot"}
    slack.conversations_history.side_effect = RuntimeError("Slack unavailable")
    monkeypatch.setattr(module, "WebClient", lambda **kwargs: slack)
    with pytest.raises(RuntimeError):
        module.summarize_failures(datetime.fromtimestamp(1000, timezone.utc))
    assert values[module.WATERMARK_KEY] == "700.000000"


def test_existing_summary_avoids_duplicate(summary, monkeypatch):
    module, values = summary
    values[module.WATERMARK_KEY] = "100.000000"
    slack = Mock()
    slack.auth_test.return_value = {"user_id": "bot"}
    batch = module.hashlib.sha256(b"100.000000:200.000000").hexdigest()[:16]
    slack.conversations_history.side_effect = [
        {
            "messages": [
                {
                    "user": "bot",
                    "ts": "101",
                    "text": "❌ Airflow Task Failed\nError: bad",
                }
            ]
        },
        {
            "messages": [
                {
                    "user": "bot",
                    "text": f"Airflow failure summary [{batch}]\nPreviously posted",
                }
            ]
        },
    ]
    monkeypatch.setattr(module, "WebClient", lambda **kwargs: slack)
    module.summarize_failures(datetime.fromtimestamp(200, timezone.utc))
    slack.chat_postMessage.assert_not_called()
    assert values[module.WATERMARK_KEY] == "200.000000"


def test_pending_batch_prevents_duplicate_on_next_scheduled_run(summary, monkeypatch):
    module, values = summary
    values[module.WATERMARK_KEY] = "100.000000"
    original_set = module.Variable.set
    failed = False

    def set_variable(key, value):
        nonlocal failed
        if key == module.WATERMARK_KEY and value == "200.000000" and not failed:
            failed = True
            raise RuntimeError("watermark write failed")
        original_set(key, value)

    monkeypatch.setattr(module.Variable, "set", set_variable)
    slack = Mock()
    slack.auth_test.return_value = {"user_id": "bot"}
    batch = module.hashlib.sha256(b"100.000000:200.000000").hexdigest()[:16]
    slack.conversations_history.side_effect = [
        {
            "messages": [
                {"user": "bot", "ts": "101", "text": "AIRFLOW TASK FAILURE error"}
            ]
        },
        {"messages": []},
        {
            "messages": [
                {"user": "bot", "text": f"🔍 Airflow failure summary [{batch}]"}
            ]
        },
    ]
    monkeypatch.setattr(module, "WebClient", lambda **kwargs: slack)
    summarize = Mock(return_value="Issue: failed")
    monkeypatch.setattr(module.bedrock_failure_summary, "summarize_alerts", summarize)

    with pytest.raises(RuntimeError, match="watermark write failed"):
        module.summarize_failures(datetime.fromtimestamp(200, timezone.utc))
    assert values[module.WATERMARK_KEY] == "100.000000"
    assert values[module.PENDING_KEY]

    module.summarize_failures(datetime.fromtimestamp(300, timezone.utc))
    assert values[module.WATERMARK_KEY] == "200.000000"
    assert values[module.PENDING_KEY] == ""
    slack.chat_postMessage.assert_called_once()
    summarize.assert_called_once()


def test_large_backlog_processes_oldest_alerts_across_runs(summary, monkeypatch):
    module, values = summary
    values[module.WATERMARK_KEY] = "100.000000"
    alerts = [
        {
            "user": "bot",
            "ts": f"{timestamp}.000000",
            "text": "AIRFLOW TASK FAILURE error",
        }
        for timestamp in range(101, 206)
    ]
    slack = Mock()
    slack.auth_test.return_value = {"user_id": "bot"}
    slack.conversations_history.side_effect = [
        {
            "messages": list(reversed(alerts[50:])),
            "response_metadata": {"next_cursor": "next"},
        },
        {"messages": list(reversed(alerts[:50]))},
        {"messages": []},
        {"messages": list(reversed(alerts[100:]))},
        {"messages": []},
    ]
    monkeypatch.setattr(module, "WebClient", lambda **kwargs: slack)
    summarize = Mock(return_value="Issue")
    monkeypatch.setattr(module.bedrock_failure_summary, "summarize_alerts", summarize)

    module.summarize_failures(datetime.fromtimestamp(300, timezone.utc))
    assert values[module.WATERMARK_KEY] == "200.000000"
    first_batch = summarize.call_args.args[0]
    assert len(first_batch) == 100
    assert first_batch[0]["ts"] == "101.000000"
    assert first_batch[-1]["ts"] == "200.000000"
    expected_id = module.hashlib.sha256(b"100.000000:200.000000").hexdigest()[:16]
    assert expected_id in slack.chat_postMessage.call_args.kwargs["text"]

    module.summarize_failures(datetime.fromtimestamp(400, timezone.utc))
    assert values[module.WATERMARK_KEY] == "400.000000"
    assert [item["ts"] for item in summarize.call_args.args[0]] == [
        f"{timestamp}.000000" for timestamp in range(201, 206)
    ]
    assert slack.chat_postMessage.call_count == 2


def test_backlog_retry_uses_the_trimmed_pending_cutoff(summary, monkeypatch):
    module, values = summary
    values[module.WATERMARK_KEY] = "100.000000"
    original_set = module.Variable.set

    def fail_first_watermark_write(key, value):
        if key == module.WATERMARK_KEY and value == "200.000000":
            monkeypatch.setattr(module.Variable, "set", original_set)
            raise RuntimeError("watermark write failed")
        original_set(key, value)

    monkeypatch.setattr(module.Variable, "set", fail_first_watermark_write)
    alerts = [
        {
            "user": "bot",
            "ts": f"{timestamp}.000000",
            "text": "AIRFLOW TASK FAILURE error",
        }
        for timestamp in range(101, 206)
    ]
    batch_id = module.hashlib.sha256(b"100.000000:200.000000").hexdigest()[:16]
    slack = Mock()
    slack.auth_test.return_value = {"user_id": "bot"}
    slack.conversations_history.side_effect = [
        {"messages": alerts},
        {"messages": []},
        {
            "messages": [
                {"user": "bot", "text": f"🔍 Airflow failure summary [{batch_id}]"}
            ]
        },
    ]
    monkeypatch.setattr(module, "WebClient", lambda **kwargs: slack)
    monkeypatch.setattr(
        module.bedrock_failure_summary, "summarize_alerts", lambda alerts: "Issue"
    )

    with pytest.raises(RuntimeError, match="watermark write failed"):
        module.summarize_failures(datetime.fromtimestamp(300, timezone.utc))
    module.summarize_failures(datetime.fromtimestamp(400, timezone.utc))
    assert values[module.WATERMARK_KEY] == "200.000000"
    slack.chat_postMessage.assert_called_once()


def test_completed_pending_batch_is_cleared_after_watermark_was_saved(
    summary, monkeypatch
):
    module, values = summary
    values[module.WATERMARK_KEY] = "200.000000"
    values[module.PENDING_KEY] = '{"start": "100.000000", "end": "200.000000"}'
    slack = Mock()
    slack.auth_test.return_value = {"user_id": "bot"}
    slack.conversations_history.return_value = {"messages": []}
    monkeypatch.setattr(module, "WebClient", lambda **kwargs: slack)

    module.summarize_failures(datetime.fromtimestamp(300, timezone.utc))
    assert values[module.WATERMARK_KEY] == "300.000000"
    assert values[module.PENDING_KEY] == ""
    slack.chat_postMessage.assert_not_called()


def test_failed_post_retries_original_window(summary, monkeypatch):
    module, values = summary
    values[module.WATERMARK_KEY] = "100.000000"
    alert = {"user": "bot", "ts": "101", "text": "AIRFLOW TASK FAILURE error"}
    slack = Mock()
    slack.auth_test.return_value = {"user_id": "bot"}
    slack.conversations_history.side_effect = [
        {"messages": [alert]},
        {"messages": []},
        {"messages": []},
        {"messages": [alert]},
    ]
    slack.chat_postMessage.side_effect = [RuntimeError("post failed"), {}]
    monkeypatch.setattr(module, "WebClient", lambda **kwargs: slack)
    monkeypatch.setattr(
        module.bedrock_failure_summary, "summarize_alerts", lambda alerts: "Issue"
    )

    with pytest.raises(RuntimeError, match="post failed"):
        module.summarize_failures(datetime.fromtimestamp(200, timezone.utc))
    module.summarize_failures(datetime.fromtimestamp(300, timezone.utc))
    assert values[module.WATERMARK_KEY] == "200.000000"
    assert slack.conversations_history.call_args.kwargs["latest"] == "200.000000"
    assert values[module.PENDING_KEY] == ""


def test_paginated_empty_scan_skips_non_alerts(summary, monkeypatch):
    module, values = summary
    values[module.WATERMARK_KEY] = "100.000000"
    slack = Mock()
    slack.auth_test.return_value = {"user_id": "bot"}
    slack.conversations_history.side_effect = [
        {
            "messages": [
                {
                    "user": "other",
                    "ts": "101",
                    "text": "AIRFLOW TASK FAILURE :x:\nNot the bot",
                }
            ],
            "response_metadata": {"next_cursor": "next"},
        },
        {
            "messages": [
                {"user": "bot", "ts": "102", "text": "Airflow failure summary [old]"}
            ]
        },
    ]
    monkeypatch.setattr(module, "WebClient", lambda **kwargs: slack)
    module.summarize_failures(datetime.fromtimestamp(200, timezone.utc))
    assert values[module.WATERMARK_KEY] == "200.000000"
    assert slack.conversations_history.call_count == 2
    slack.chat_postMessage.assert_not_called()


def test_post_failure_does_not_advance_watermark(summary, monkeypatch):
    module, values = summary
    values[module.WATERMARK_KEY] = "100.000000"
    slack = Mock()
    slack.auth_test.return_value = {"user_id": "bot"}
    slack.conversations_history.side_effect = [
        {
            "messages": [
                {
                    "user": "bot",
                    "ts": "101",
                    "text": "❌ Airflow Task Failed\nError: bad",
                }
            ]
        },
        {"messages": []},
    ]
    slack.chat_postMessage.side_effect = RuntimeError("post failed")
    runtime = Mock()
    runtime.converse.return_value = {
        "output": {"message": {"content": [{"text": "Possible cause"}]}},
        "stopReason": "end_turn",
    }
    monkeypatch.setattr(module, "WebClient", lambda **kwargs: slack)
    monkeypatch.setattr(
        module.bedrock_failure_summary, "aws_client", lambda *args, **kwargs: runtime
    )
    with pytest.raises(RuntimeError):
        module.summarize_failures(datetime.fromtimestamp(200, timezone.utc))
    assert values[module.WATERMARK_KEY] == "100.000000"


def test_slack_emoji_shortcode_is_recognized(summary, monkeypatch):
    module, values = summary
    values[module.WATERMARK_KEY] = "100.000000"
    slack = Mock()
    slack.auth_test.return_value = {"user_id": "bot"}
    slack.conversations_history.side_effect = [
        {
            "messages": [
                {
                    "user": "bot",
                    "ts": "101",
                    "text": ":x: Airflow Task Failed\nError: bad",
                }
            ]
        },
        {"messages": []},
    ]
    runtime = Mock()
    runtime.converse.return_value = {
        "output": {"message": {"content": [{"text": "Possible cause"}]}},
        "stopReason": "end_turn",
    }
    monkeypatch.setattr(module, "WebClient", lambda **kwargs: slack)
    monkeypatch.setattr(
        module.bedrock_failure_summary, "aws_client", lambda *args, **kwargs: runtime
    )
    module.summarize_failures(datetime.fromtimestamp(200, timezone.utc))
    runtime.converse.assert_called_once()
    slack.chat_postMessage.assert_called_once()


def test_tool_config_remains_present_after_tool_budget(summary, monkeypatch):
    module, _ = summary
    bedrock = module.bedrock_failure_summary
    runtime = Mock()
    runtime.converse.side_effect = [
        {
            "stopReason": "tool_use",
            "output": {
                "message": {
                    "role": "assistant",
                    "content": [
                        {
                            "toolUse": {
                                "toolUseId": f"call{i}",
                                "name": "query_database",
                                "input": {},
                            }
                        }
                        for i in range(bedrock.MAX_TOOL_CALLS)
                    ],
                }
            },
        },
        {
            "stopReason": "end_turn",
            "output": {
                "message": {
                    "content": [
                        {
                            "text": "<thinking>hidden</thinking>\nCause: unknown\nCheck: logs"
                        }
                    ]
                }
            },
        },
    ]
    monkeypatch.setattr(bedrock, "aws_client", lambda *args, **kwargs: runtime)
    monkeypatch.setattr(
        bedrock.diagnostic_database, "configured_tables", lambda: ["positions"]
    )
    monkeypatch.setattr(bedrock, "_run_tool", lambda *args: {"rows": []})
    result = bedrock.summarize_alerts([{"text": "failure"}])
    assert "Cause: unknown" in result
    assert "thinking" not in result
    assert len(runtime.converse.call_args_list) == 2
    assert all("toolConfig" in call.kwargs for call in runtime.converse.call_args_list)


def test_default_sonnet_has_room_for_reasoning(summary, monkeypatch):
    module, _ = summary
    bedrock = module.bedrock_failure_summary
    runtime = Mock()
    runtime.converse.return_value = {
        "stopReason": "end_turn",
        "output": {"message": {"content": [{"text": "Cause: unknown\nCheck: logs"}]}},
    }
    monkeypatch.delenv("BEDROCK_MODEL_ID", raising=False)
    monkeypatch.setattr(bedrock, "aws_client", lambda *args, **kwargs: runtime)
    monkeypatch.setattr(bedrock.diagnostic_database, "configured_tables", lambda: [])
    bedrock.summarize_alerts([{"text": "failure"}])
    request = runtime.converse.call_args.kwargs
    assert request["modelId"] == "us.anthropic.claude-sonnet-5-5"
    assert request["inferenceConfig"]["maxTokens"] == 4096
    assert request["additionalModelRequestFields"]["output_config"]["effort"] == "low"


def test_long_summary_is_not_truncated(summary, monkeypatch):
    module, _ = summary
    bedrock = module.bedrock_failure_summary
    issue = "Issue: " + "detail " * 40 + "important ending"
    check = "Check: " + "step " * 50 + "final action"
    runtime = Mock()
    runtime.converse.return_value = {
        "stopReason": "end_turn",
        "output": {"message": {"content": [{"text": issue + "\n\n" + check}]}},
    }
    monkeypatch.setattr(bedrock, "aws_client", lambda *args, **kwargs: runtime)
    monkeypatch.setattr(bedrock.diagnostic_database, "configured_tables", lambda: [])
    result = bedrock.summarize_alerts([{"text": "failure"}])
    assert result == issue + "\n\n" + check


def test_model_selects_fund_diagnostic(summary, monkeypatch):
    module, _ = summary
    bedrock = module.bedrock_failure_summary
    runtime = Mock()
    runtime.converse.side_effect = [
        {
            "stopReason": "tool_use",
            "output": {
                "message": {
                    "role": "assistant",
                    "content": [
                        {
                            "toolUse": {
                                "toolUseId": "a",
                                "name": "inspect_aggregate_returns",
                                "input": {},
                            }
                        }
                    ],
                }
            },
        },
        {
            "stopReason": "end_turn",
            "output": {
                "message": {"content": [{"text": "Issue: stale\nCheck: ingestion"}]}
            },
        },
    ]
    monkeypatch.setattr(bedrock, "aws_client", lambda *args, **kwargs: runtime)
    monkeypatch.setattr(
        bedrock.diagnostic_database,
        "configured_tables",
        lambda: ["delta_nav", "all_fund_returns"],
    )
    inspect = Mock(
        return_value={
            "return_mismatches": [
                {"missing_funds_previously_present": ["brigham_capital"]}
            ]
        }
    )
    monkeypatch.setattr(
        bedrock.diagnostic_database, "inspect_aggregate_returns", inspect
    )
    bedrock.summarize_alerts([{"text": "Task: all_fund_returns_math"}])
    inspect.assert_called_once()
    assert "brigham_capital" in str(runtime.converse.call_args.kwargs["messages"])


def test_invalid_column_log_does_not_include_filter_value(summary, caplog):
    module, _ = summary
    bedrock = module.bedrock_failure_summary
    call = {
        "name": "query_database",
        "input": {
            "table": "positions",
            "columns": ["bad_column"],
            "filters": [
                {"column": "symbol", "operator": "eq", "value": "private-value"}
            ],
        },
    }
    result = bedrock._run_tool(call, ["positions"])
    assert "bad_column" in result["error"]
    assert "bad_column" in caplog.text
    assert "private-value" not in caplog.text
