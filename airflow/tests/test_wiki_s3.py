from datetime import datetime
from unittest.mock import MagicMock

import boto3
import pytest
from botocore.exceptions import ClientError
from moto import mock_aws

from include.wiki_s3 import build_url_and_key, object_exists


@pytest.mark.parametrize(
    "date, expected_url, expected_key",
    [
        pytest.param(
            datetime(2026, 11, 12, 7),
            "https://dumps.wikimedia.org/other/pageviews/2026/2026-11/pageviews-20261112-070000.gz",
            "pageviews/dt=2026-11-12/pageviews-20261112-070000.gz",
            id="2026-11-12-07:00",
        ),
        pytest.param(
            datetime(2026, 1, 5, 0),
            "https://dumps.wikimedia.org/other/pageviews/2026/2026-01/pageviews-20260105-000000.gz",
            "pageviews/dt=2026-01-05/pageviews-20260105-000000.gz",
            id="2026-01-05-00:00",
        ),
    ],
)
def test_build_url_and_key(date, expected_url, expected_key):
    url, key = build_url_and_key(date)
    assert url == expected_url
    assert key == expected_key


@pytest.fixture(autouse=True)
def fake_aws_credentials(monkeypatch):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "eu-central-1")


@mock_aws
def test_object_exists():

    s3 = boto3.client("s3", region_name="eu-central-1")

    bucket = "test-bucket"
    s3.create_bucket(
        Bucket=bucket, CreateBucketConfiguration={"LocationConstraint": "eu-central-1"}
    )
    key = "pageviews/dt=2026-11-12/pageviews-20261112-070000.gz"
    s3.put_object(Bucket=bucket, Key=key, Body=b"aaa")

    assert object_exists(s3, bucket, key) is True
    assert object_exists(s3, bucket, "different.gz") is False


def test_object_exists_403():
    s3 = MagicMock()

    error = ClientError(
        {"Error": {"Code": "403", "Message": "Forbidden"}},
        "HeadObject",
    )

    s3.head_object.side_effect = error

    with pytest.raises(ClientError):
        object_exists(s3, "bucket", "key")
