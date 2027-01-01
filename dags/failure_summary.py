"""Summarize failure alerts from Slack without advancing past failed runs."""

import hashlib
import json
import logging
import os
import re
from datetime import timedelta
from decimal import Decimal

import dotenv
from airflow.sdk import Variable
import bedrock_failure_summary
from slack_sdk import WebClient

dotenv.load_dotenv(override=True)
logger = logging.getLogger(__name__)
WATERMARK_KEY = "failure_summary_slack_watermark"
PENDING_KEY = "failure_summary_pending_batch"
SUMMARY_MARKER = "Airflow failure summary"
MAX_ALERTS = 100


def _history(client, channel, oldest, latest=None):
    cursor = None
    while True:
        args = {"channel": channel, "oldest": oldest, "limit": 200, "inclusive": True}
        if latest is not None:
            args["latest"] = latest
        if cursor:
            args["cursor"] = cursor
        response = client.conversations_history(**args)
        yield from response.get("messages", [])
        cursor = response.get("response_metadata", {}).get("next_cursor", "")
        if not cursor:
            break


def _redact(text):
    text = re.sub(r"(?i)\b(?:bearer|basic)[ \t]+[^\s,;\"']+", "[REDACTED]", text)
    text = re.sub(
        r"""(?i)(["']?)([a-z0-9_.-]*(?:password|secret|token|api[_-]?key|authorization)[a-z0-9_.-]*)\1\s*[:=]\s*(?:"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|[^\s,;}\]]+)""",
        r"\2=[REDACTED]",
        text,
    )
    text = re.sub(
        r"\b(?:xox[baprs]-[A-Za-z0-9-]+|AKIA[A-Z0-9]{16})\b", "[REDACTED]", text
    )
    return text[:3000]


def summarize_failures(run_start):
    token = os.environ["SLACK_BOT_TOKEN"]
    channel = os.environ["SLACK_CHANNEL_ID"]
    end = str(Decimal(str(run_start.timestamp())).quantize(Decimal("0.000001")))
    default_start = str(
        Decimal(str((run_start - timedelta(minutes=5)).timestamp())).quantize(
            Decimal("0.000001")
        )
    )
    start = Variable.get(WATERMARK_KEY, default=None)
    if start is None:
        start = default_start
        Variable.set(WATERMARK_KEY, start)

    pending_value = Variable.get(PENDING_KEY, default=None)
    pending = json.loads(pending_value) if pending_value else None
    if pending:
        if Decimal(start) >= Decimal(pending["end"]):
            Variable.set(PENDING_KEY, "")
            pending = None
        elif Decimal(start) != Decimal(pending["start"]):
            raise ValueError("Pending batch does not match the current watermark")
        else:
            start, end = pending["start"], pending["end"]
    if Decimal(start) >= Decimal(end):
        return

    slack = WebClient(token=token)
    bot_user = slack.auth_test()["user_id"]
    batch_id = hashlib.sha256(f"{start}:{end}".encode()).hexdigest()[:16]
    marker = f"{SUMMARY_MARKER} [{batch_id}]"

    def already_posted():
        return any(
            m.get("user") == bot_user
            and m.get("text", "").startswith((marker, "🔍 " + marker))
            for m in _history(slack, channel, end)
        )

    if pending and already_posted():
        Variable.set(WATERMARK_KEY, end)
        Variable.set(PENDING_KEY, "")
        return

    alerts = []
    for message in _history(slack, channel, start, end):
        ts = message.get("ts", "0")
        text = message.get("text", "")
        if (
            Decimal(start) < Decimal(ts) <= Decimal(end)
            and message.get("user") == bot_user
            and text.startswith(
                (
                    "AIRFLOW TASK FAILURE",
                    "❌ Airflow Task Failed\n",
                    ":x: Airflow Task Failed\n",
                )
            )
        ):
            alerts.append({"ts": ts, "text": _redact(text)})
    alerts.sort(key=lambda item: Decimal(item["ts"]))
    logger.info("Found %d failure alerts in the Slack window", len(alerts))
    if not alerts:
        if pending:
            raise ValueError(
                "Pending batch alerts are unavailable; watermark unchanged"
            )
        logger.info("No failures to process; skipping Bedrock")
        Variable.set(WATERMARK_KEY, end)
        return

    if not pending and len(alerts) > MAX_ALERTS:
        alerts = alerts[:MAX_ALERTS]
        end = alerts[-1]["ts"]
        batch_id = hashlib.sha256(f"{start}:{end}".encode()).hexdigest()[:16]
        marker = f"{SUMMARY_MARKER} [{batch_id}]"
        logger.info(
            "Processing %d alerts; remaining alerts will be picked up later",
            len(alerts),
        )

    if not pending:
        Variable.set(PENDING_KEY, json.dumps({"start": start, "end": end}))
    # Keep compatibility with summaries posted before pending batches existed.
    if not pending and already_posted():
        Variable.set(WATERMARK_KEY, end)
        Variable.set(PENDING_KEY, "")
        return

    output = "🔍 " + marker + "\n\n" + bedrock_failure_summary.summarize_alerts(alerts)
    slack.chat_postMessage(
        channel=channel, text=output, unfurl_links=False, unfurl_media=False
    )
    Variable.set(WATERMARK_KEY, end)
    Variable.set(PENDING_KEY, "")
