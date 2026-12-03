import json
from types import SimpleNamespace

import boto3
import pytest
from moto import mock_aws

import handlers


@pytest.fixture
def aws_env(monkeypatch):
    """Spin up in-memory DynamoDB tables and SQS queues via moto."""
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)

    with mock_aws():
        ddb = boto3.resource("dynamodb", region_name="us-east-1")
        ddb.create_table(
            TableName="jobs-test",
            KeySchema=[{"AttributeName": "url_hash", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "url_hash", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )
        profiles_table = ddb.create_table(
            TableName="profiles-test",
            KeySchema=[{"AttributeName": "profile_id", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "profile_id", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )

        sqs = boto3.client("sqs", region_name="us-east-1")
        scrape_q = sqs.create_queue(QueueName="scrape-test")["QueueUrl"]
        discord_q = sqs.create_queue(QueueName="discord-test")["QueueUrl"]

        monkeypatch.setenv("JOBS_TABLE_NAME", "jobs-test")
        monkeypatch.setenv("PROFILES_TABLE_NAME", "profiles-test")
        monkeypatch.setenv("SCRAPE_QUEUE_URL", scrape_q)
        monkeypatch.setenv("DISCORD_QUEUE_URL", discord_q)
        monkeypatch.setenv("SQS_MAX_DELAY_SECONDS", "0")

        yield {
            "ddb": ddb,
            "profiles_table": profiles_table,
            "sqs": sqs,
            "scrape_q": scrape_q,
            "discord_q": discord_q,
        }


def _seed_two_profiles(profiles_table):
    shared_board = [{"company": "Acme", "url": "https://boards.greenhouse.io/acme", "seed_mode": False}]
    profiles_table.put_item(
        Item={
            "profile_id": "sid",
            "active": True,
            "discord_webhook_url": "https://discord.test/webhook/sid",
            "title_keywords": ["software", "data"],
            "seniority_flags": ["senior"],
            "location_keywords": ["toronto", "ontario", "remote"],
            "desc_keywords": ["python"],
            "boards": shared_board,
        }
    )
    profiles_table.put_item(
        Item={
            "profile_id": "family",
            "active": True,
            "discord_webhook_url": "https://discord.test/webhook/family",
            "title_keywords": ["analyst", "data"],
            "seniority_flags": ["senior"],
            "location_keywords": ["toronto", "ontario", "remote"],
            "desc_keywords": ["sql"],
            "boards": shared_board,
        }
    )


def test_shared_board_dedupes_and_fans_out_to_both_profiles(aws_env, monkeypatch):
    _seed_two_profiles(aws_env["profiles_table"])

    board_calls = []

    def fake_fetch(board_url, **_kwargs):
        board_calls.append(board_url)
        return [
            {
                "url": "https://boards.greenhouse.io/acme/jobs/101",
                "title": "Data Engineer",
                "location": "Toronto, ON",
                "workplace_type": None,
            },
            {
                "url": "https://boards.greenhouse.io/acme/jobs/102",
                "title": "Senior Data Engineer",
                "location": "Toronto, ON",
                "workplace_type": None,
            },
        ]

    monkeypatch.setattr(handlers, "fetch_board_listings", fake_fetch)
    monkeypatch.setattr(
        handlers,
        "extract_job",
        lambda url, proxy_url=None: {
            "method": "greenhouse_api",
            "url": url,
            "title": "Data Engineer",
            "location": "Toronto, ON",
            "description": "Use Python and SQL daily.",
        },
    )

    # 1. Discover scrapes the shared board once and skips the Senior role
    res = handlers.discover_handler({}, None)
    assert len(board_calls) == 1
    assert res == {"enqueued": 1, "errors": []}

    # 2. Extract runs once and queues 2 alerts (one per profile)
    sqs = aws_env["sqs"]
    scrape_msgs = sqs.receive_message(QueueUrl=aws_env["scrape_q"])["Messages"]
    extract_res = handlers.extract_handler(
        {"Records": [{"messageId": m["MessageId"], "body": m["Body"]} for m in scrape_msgs]},
        None,
    )
    assert extract_res == {"batchItemFailures": []}

    # 3. Re-running discover skips job 101 because both profiles are in evaluated_profiles
    assert handlers.discover_handler({}, None)["enqueued"] == 0

    # 4. Notify routes each profile to its own Discord webhook
    posted_urls = []
    monkeypatch.setattr(
        handlers.cffi_requests,
        "post",
        lambda url, json, timeout=10: posted_urls.append(url) or SimpleNamespace(status_code=204),
    )

    discord_msgs = sqs.receive_message(
        QueueUrl=aws_env["discord_q"], MaxNumberOfMessages=10
    )["Messages"]
    notify_res = handlers.notify_handler(
        {"Records": [{"messageId": m["MessageId"], "body": m["Body"]} for m in discord_msgs]},
        None,
    )
    assert notify_res == {"batchItemFailures": []}
    assert set(posted_urls) == {
        "https://discord.test/webhook/sid",
        "https://discord.test/webhook/family",
    }


def test_notify_returns_only_failed_profile_for_retry(aws_env, monkeypatch):
    _seed_two_profiles(aws_env["profiles_table"])

    def fake_post(url, json, timeout=10):
        # Simulate HTTP 429 rate limit for one profile only
        return SimpleNamespace(status_code=429 if "family" in url else 204)

    monkeypatch.setattr(handlers.cffi_requests, "post", fake_post)

    records = [
        {
            "messageId": "msg-sid",
            "body": json.dumps({
                "profile_id": "sid",
                "url_hash": "hash-1",
                "company": "Acme",
                "title": "Data Engineer",
                "location": "Toronto, ON",
                "url": "https://example.com/1",
                "match_reasons": ["python"],
            }),
        },
        {
            "messageId": "msg-family",
            "body": json.dumps({
                "profile_id": "family",
                "url_hash": "hash-1",
                "company": "Acme",
                "title": "Data Engineer",
                "location": "Toronto, ON",
                "url": "https://example.com/1",
                "match_reasons": ["sql"],
            }),
        },
    ]

    result = handlers.notify_handler({"Records": records}, None)
    assert result == {"batchItemFailures": [{"itemIdentifier": "msg-family"}]}