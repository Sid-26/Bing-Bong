import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import boto3
import pytest
from botocore.exceptions import ClientError
from moto import mock_aws

import handlers
from db import DynamoJobStore
from profiles import list_profile_ids, load_profile_config, load_webhook_url
from utils import canonicalize_url, hash_url

BUCKET = "job-scraper-config-test"
ACME_URL = "https://boards.greenhouse.io/acme"
GLOBEX_URL = "https://boards.greenhouse.io/globex"


@pytest.fixture
def aws_env(monkeypatch):
    """In-memory DynamoDB jobs table, S3 config bucket and SQS queues via moto."""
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

        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket=BUCKET)

        sqs = boto3.client("sqs", region_name="us-east-1")
        scrape_q = sqs.create_queue(QueueName="scrape-test")["QueueUrl"]
        discord_q = sqs.create_queue(QueueName="discord-test")["QueueUrl"]

        monkeypatch.setenv("JOBS_TABLE_NAME", "jobs-test")
        monkeypatch.setenv("CONFIG_BUCKET", BUCKET)
        monkeypatch.setenv("SCRAPE_QUEUE_URL", scrape_q)
        monkeypatch.setenv("DISCORD_QUEUE_URL", discord_q)
        monkeypatch.setenv("SQS_MAX_DELAY_SECONDS", "0")

        yield {
            "ddb": ddb,
            "s3": s3,
            "sqs": sqs,
            "scrape_q": scrape_q,
            "discord_q": discord_q,
        }


def _put_json(s3, key, obj):
    s3.put_object(Bucket=BUCKET, Key=key, Body=json.dumps(obj).encode("utf-8"))


def _boards(*urls):
    """companies.json shape: {ats: [{name, url}, ...]}"""
    return {
        "greenhouse": [{"name": url.rsplit("/", 1)[-1].title(), "url": url} for url in urls]
    }


def _add_profile(env, profile_id, search_config, boards, *, webhook=None, active=True, seed_mode=False):
    """A profile is a folder in S3: config.json (search settings, webhook, flags) and companies.json."""
    config = {**search_config, "active": active, "seed_mode": seed_mode}
    if webhook:
        config["discord_webhook_url"] = webhook
    _put_json(env["s3"], f"profiles/{profile_id}/config.json", config)
    if boards is not None:
        _put_json(env["s3"], f"profiles/{profile_id}/companies.json", boards)


def _seed_two_profiles(env):
    """Two profiles with their own filters that watch the same board."""
    _add_profile(
        env,
        "sid",
        {
            "title_keywords": ["software", "data"],
            "seniority_flags": ["senior"],
            "location_keywords": ["toronto", "ontario", "remote"],
            "desc_keywords": ["python"],
        },
        _boards(ACME_URL),
        webhook="https://discord.test/webhook/sid",
    )
    _add_profile(
        env,
        "family",
        {
            "title_keywords": ["analyst", "data"],
            "seniority_flags": ["senior"],
            "location_keywords": ["toronto", "ontario", "remote"],
            "desc_keywords": ["sql"],
        },
        _boards(ACME_URL),
        webhook="https://discord.test/webhook/family",
    )


def test_shared_board_dedupes_and_fans_out_to_both_profiles(aws_env, monkeypatch):
    _seed_two_profiles(aws_env)

    board_calls = []

    # Mirrors the real fetch_board_listings signature so a bad call would fail here
    def fake_fetch(board_url, max_pages=5, proxy_url=None, facets=None):
        board_calls.append((board_url, max_pages))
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
    assert board_calls == [(ACME_URL, 2)]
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

    # 4. Notify routes each profile to its own Discord webhook (read from its config.json)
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


def test_profiles_with_different_companies_fetch_separate_boards(aws_env, monkeypatch):
    _add_profile(aws_env, "sid", {"title_keywords": ["data"]}, _boards(ACME_URL))
    _add_profile(aws_env, "other", {"title_keywords": ["nurse"]}, _boards(GLOBEX_URL))

    board_calls = []

    def fake_fetch(board_url, max_pages=5, proxy_url=None, facets=None):
        board_calls.append(board_url)
        return []

    monkeypatch.setattr(handlers, "fetch_board_listings", fake_fetch)

    res = handlers.discover_handler({}, None)

    assert sorted(board_calls) == [ACME_URL, GLOBEX_URL]
    assert res == {"enqueued": 0, "errors": []}


def test_workday_facets_are_passed_to_fetch(aws_env, monkeypatch):
    facets = {"Country": ["abc123"]}
    _add_profile(
        aws_env,
        "sid",
        {"title_keywords": ["data"]},
        {
            "workday": [
                {
                    "name": "RBC",
                    "url": "https://rbc.wd3.myworkdayjobs.com/en-US/RBCGLOBAL1",
                    "facets": facets,
                }
            ]
        },
    )

    seen = []

    def fake_fetch(board_url, max_pages=5, proxy_url=None, facets=None):
        seen.append(facets)
        return []

    monkeypatch.setattr(handlers, "fetch_board_listings", fake_fetch)
    handlers.discover_handler({}, None)

    assert seen == [facets]


def test_discover_skips_inactive_and_broken_profiles(aws_env, monkeypatch):
    # ok: valid config.json and companies.json
    _add_profile(aws_env, "ok", {"title_keywords": ["data"]}, _boards(ACME_URL))
    # off: "active": false in its config.json, so never scraped even though its files are fine
    _add_profile(aws_env, "off", {"title_keywords": ["data"]}, _boards(GLOBEX_URL), active=False)
    # broken: its config.json is invalid JSON
    aws_env["s3"].put_object(Bucket=BUCKET, Key="profiles/broken/config.json", Body=b"{not json")

    board_calls = []

    def fake_fetch(board_url, max_pages=5, proxy_url=None, facets=None):
        board_calls.append(board_url)
        return []

    monkeypatch.setattr(handlers, "fetch_board_listings", fake_fetch)

    res = handlers.discover_handler({}, None)

    assert board_calls == [ACME_URL]
    assert res == {"enqueued": 0, "errors": []}


def test_load_profile_config_returns_search_settings_and_flat_companies(aws_env):
    _put_json(aws_env["s3"], "profiles/sid/config.json", {"title_keywords": ["data"]})
    _put_json(aws_env["s3"], "profiles/sid/companies.json", _boards(ACME_URL))

    cfg = load_profile_config("sid")

    assert cfg["profile_id"] == "sid"
    assert cfg["title_keywords"] == ["data"]
    assert cfg["companies"] == [{"name": "Acme", "url": ACME_URL, "ats": "greenhouse"}]


def test_list_profile_ids_returns_the_folders_under_profiles(aws_env):
    _add_profile(aws_env, "sid", {}, _boards(ACME_URL))
    _add_profile(aws_env, "healthcare", {}, _boards(GLOBEX_URL))
    # Files that are not profile folders are ignored
    aws_env["s3"].put_object(Bucket=BUCKET, Key="profiles/README.txt", Body=b"hi")
    aws_env["s3"].put_object(Bucket=BUCKET, Key="other/config.json", Body=b"{}")

    assert sorted(list_profile_ids()) == ["healthcare", "sid"]


def test_load_webhook_url_reads_only_active_profiles_with_a_webhook(aws_env):
    _add_profile(aws_env, "sid", {}, None, webhook="https://discord.test/webhook/sid")
    _add_profile(aws_env, "off", {}, None, webhook="https://discord.test/webhook/off", active=False)
    _add_profile(aws_env, "nohook", {}, None)

    assert load_webhook_url("sid") == "https://discord.test/webhook/sid"
    assert load_webhook_url("off") is None  # inactive
    assert load_webhook_url("nohook") is None  # no webhook set
    with pytest.raises(ClientError):
        load_webhook_url("ghost")  # no config.json at all


def test_notify_fails_messages_when_the_profile_config_is_missing(aws_env, monkeypatch):
    monkeypatch.setattr(
        handlers.cffi_requests,
        "post",
        lambda url, json, timeout=10: pytest.fail("nothing should be posted"),
    )
    record = {
        "messageId": "msg-ghost",
        "body": json.dumps({
            "profile_id": "ghost",
            "url_hash": "hash-1",
            "company": "Acme",
            "title": "Data Engineer",
            "location": "Toronto, ON",
            "url": "https://example.com/1",
            "match_reasons": [],
        }),
    }

    # Retried by SQS instead of silently dropped, in case the config read was transient
    result = handlers.notify_handler({"Records": [record]}, None)
    assert result == {"batchItemFailures": [{"itemIdentifier": "msg-ghost"}]}


def test_notify_returns_only_failed_profile_for_retry(aws_env, monkeypatch):
    _seed_two_profiles(aws_env)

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


def test_notify_skips_already_notified_and_duplicate_alerts(aws_env, monkeypatch):
    _seed_two_profiles(aws_env)
    # hash-a was already alerted to sid in an earlier run
    aws_env["ddb"].Table("jobs-test").put_item(
        Item={"url_hash": "hash-a", "notified_profiles": {"sid"}}
    )

    posted = []
    monkeypatch.setattr(
        handlers.cffi_requests,
        "post",
        lambda url, json, timeout=10: posted.append(json) or SimpleNamespace(status_code=204),
    )

    def record(msg_id, url_hash):
        return {
            "messageId": msg_id,
            "body": json.dumps({
                "profile_id": "sid",
                "url_hash": url_hash,
                "company": "Acme",
                "title": "Data Engineer",
                "location": "Toronto, ON",
                "url": f"https://example.com/{url_hash}",
                "match_reasons": ["python"],
            }),
        }

    result = handlers.notify_handler(
        {"Records": [record("m1", "hash-a"), record("m2", "hash-b"), record("m3", "hash-b")]},
        None,
    )

    # hash-a is skipped (already sent), hash-b is posted once despite arriving twice,
    # and the skipped messages are acknowledged rather than retried
    assert result == {"batchItemFailures": []}
    assert len(posted) == 1
    assert [e["url"] for e in posted[0]["embeds"]] == ["https://example.com/hash-b"]


def test_failed_extraction_marks_row_processed_only_on_last_attempt(aws_env, monkeypatch):
    _add_profile(
        aws_env,
        "sid",
        {"title_keywords": ["data"], "location_keywords": ["toronto"]},
        _boards(ACME_URL),
    )
    job_url = "https://boards.greenhouse.io/acme/jobs/101"
    key = {"url_hash": hash_url(canonicalize_url(job_url))}
    jobs = aws_env["ddb"].Table("jobs-test")

    monkeypatch.setattr(
        handlers,
        "fetch_board_listings",
        lambda board_url, **_kwargs: [
            {"url": job_url, "title": "Data Engineer", "location": "Toronto, ON", "workplace_type": None}
        ],
    )

    def broken_extract(url, proxy_url=None):
        raise RuntimeError("blocked")

    monkeypatch.setattr(handlers, "extract_job", broken_extract)

    # 1. Discover queues the URL
    assert handlers.discover_handler({}, None)["enqueued"] == 1
    msg = aws_env["sqs"].receive_message(QueueUrl=aws_env["scrape_q"])["Messages"][0]

    def deliver(receive_count):
        record = {
            "messageId": msg["MessageId"],
            "body": msg["Body"],
            "attributes": {"ApproximateReceiveCount": str(receive_count)},
        }
        return handlers.extract_handler({"Records": [record]}, None)

    # 2. Earlier attempts fail and are retried by SQS, but leave no mark
    assert len(deliver(1)["batchItemFailures"]) == 1
    assert "Item" not in jobs.get_item(Key=key)

    # 3. The last attempt marks the posting processed
    assert len(deliver(3)["batchItemFailures"]) == 1
    row = jobs.get_item(Key=key)["Item"]
    assert row["is_active"] is False
    assert "first_seen_at" in row
    assert "company" not in row  # stays out of the company index

    # 4. Discover now skips it instead of re-queuing it every run
    assert handlers.discover_handler({}, None)["enqueued"] == 0


def test_evaluation_never_reactivates_an_inactive_row(aws_env):
    store = DynamoJobStore()
    jobs = aws_env["ddb"].Table("jobs-test")
    url = "https://boards.greenhouse.io/acme/jobs/101"
    key = {"url_hash": hash_url(canonicalize_url(url))}

    store.record_job_evaluation({"url": url, "title": "Data Engineer"}, "Acme", ["sid"])
    assert jobs.get_item(Key=key)["Item"]["is_active"] is True

    # The cron job marks it processed
    jobs.update_item(
        Key=key, UpdateExpression="SET is_active = :f", ExpressionAttributeValues={":f": False}
    )

    # Evaluating it again for another profile must not flip it back
    store.record_job_evaluation({"url": url, "title": "Data Engineer"}, "Acme", ["family"])
    row = jobs.get_item(Key=key)["Item"]
    assert row["is_active"] is False
    assert row["evaluated_profiles"] == {"sid", "family"}


def test_touch_existing_refreshes_last_seen_but_never_sets_is_active(aws_env):
    store = DynamoJobStore()
    jobs = aws_env["ddb"].Table("jobs-test")
    url = "https://boards.greenhouse.io/acme/jobs/101"
    key = {"url_hash": hash_url(canonicalize_url(url))}

    store.record_job_evaluation({"url": url, "title": "Data Engineer"}, "Acme", ["sid"])
    # Fixed old timestamp so the assertion does not depend on the clock ticking
    old = "2000-01-01T00:00:00+00:00"
    jobs.update_item(
        Key=key,
        UpdateExpression="SET is_active = :f, last_seen_at = :old",
        ExpressionAttributeValues={":f": False, ":old": old},
    )

    store.filter_pending_urls({url: ["sid"]}, touch_existing=True)

    row = jobs.get_item(Key=key)["Item"]
    assert row["last_seen_at"] > old
    assert row["is_active"] is False


def _put_job_row(jobs, url_hash, is_active, age_days):
    first_seen = (datetime.now(timezone.utc) - timedelta(days=age_days)).isoformat()
    jobs.put_item(Item={"url_hash": url_hash, "is_active": is_active, "first_seen_at": first_seen})


def test_cleanup_deletes_only_inactive_rows_past_the_age_limit(aws_env):
    jobs = aws_env["ddb"].Table("jobs-test")
    _put_job_row(jobs, "old-inactive", False, 30)
    _put_job_row(jobs, "recent-inactive", False, 2)
    _put_job_row(jobs, "old-active", True, 30)

    result = handlers.cleanup_handler({}, None)

    assert result == {"deleted": 1}
    remaining = {item["url_hash"] for item in jobs.scan()["Items"]}
    assert remaining == {"recent-inactive", "old-active"}


def test_cleanup_respects_max_deletes_per_run(aws_env, monkeypatch):
    jobs = aws_env["ddb"].Table("jobs-test")
    for name in ("old-1", "old-2", "old-3"):
        _put_job_row(jobs, name, False, 30)
    monkeypatch.setenv("CLEANUP_MAX_DELETES", "2")

    assert handlers.cleanup_handler({}, None) == {"deleted": 2}
    assert len(jobs.scan()["Items"]) == 1

    # The next run picks up the rest
    assert handlers.cleanup_handler({}, None) == {"deleted": 1}
    assert jobs.scan()["Items"] == []
