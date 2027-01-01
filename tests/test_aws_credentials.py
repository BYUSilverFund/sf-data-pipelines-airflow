from pathlib import Path
from unittest.mock import Mock

import pytest


@pytest.fixture
def s3_module(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).parents[1] / "dags"))
    from aws import s3

    return s3


def test_role_credentials_take_precedence(s3_module, monkeypatch):
    monkeypatch.setenv("CREDENTIAL_TYPE", "iam")
    session = Mock()
    session.get_credentials.return_value = object()
    monkeypatch.setattr(s3_module.botocore.session, "get_session", lambda: session)
    boto_session = Mock()
    monkeypatch.setattr(s3_module.boto3, "Session", lambda **kwargs: boto_session)
    client = s3_module.aws_client("bedrock-runtime", "key", "secret", "us-west-2")
    assert client is boto_session.client.return_value
    boto_session.client.assert_called_once_with(
        "bedrock-runtime", region_name="us-west-2"
    )


def test_missing_role_falls_back_to_keys(s3_module, monkeypatch):
    monkeypatch.setenv("CREDENTIAL_TYPE", "iam")
    session = Mock()
    session.get_credentials.return_value = None
    monkeypatch.setattr(s3_module.botocore.session, "get_session", lambda: session)
    client = Mock()
    monkeypatch.setattr(s3_module.boto3, "client", client)
    s3_module.aws_client("s3", "key", "secret", "us-west-2")
    client.assert_called_once_with(
        "s3",
        aws_access_key_id="key",
        aws_secret_access_key="secret",
        region_name="us-west-2",
    )
