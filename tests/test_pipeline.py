import json
import logging
import time
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

import boto3
import pytest
from botocore.exceptions import ClientError
from moto import mock_aws

import db
import handlers
from db import DynamoJobStore
from profiles import list_profile_ids, load_notify_settings, load_profile_config
from utils import (
    canonicalize_url,
    days_since,
    format_posted_date,
    hash_url,
    posted_iso_date,
    within_age_window,
    workday_posted_days,
)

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
    """Boards file shape: {ats: [{name, url}, ...]}"""
    return {
        "greenhouse": [{"name": url.rsplit("/", 1)[-1].title(), "url": url} for url in urls]
    }


def _add_profile(env, profile_id, search_config, boards, *, webhook=None, active=True, seed_mode=False):
    """A profile is a folder in S3: config.json (search settings, webhook, flags) plus a
    boards file that config.json names with boards_file (here inside the same folder)."""
    boards_key = f"profiles/{profile_id}/boards.json"
    config = {**search_config, "active": active, "seed_mode": seed_mode, "boards_file": boards_key}
    if webhook:
        config["discord_webhook_url"] = webhook
    _put_json(env["s3"], f"profiles/{profile_id}/config.json", config)
    if boards is not None:
        _put_json(env["s3"], boards_key, boards)


def _seed_two_profiles(env):
    """Two profiles with their own filters that watch the same board."""
    _add_profile(
        env,
        "sid",
        {
            "title_keywords": ["software", "data"],
            "blacklist": ["senior"],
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
            "blacklist": ["senior"],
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
    def fake_fetch(
        board_url, max_pages=5, proxy_url=None, facets=None, search_text=None, ignored_facets=None
    ):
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
        lambda url, proxy_url=None, deadline=None: {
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
    assert "proxy_url" not in json.loads(scrape_msgs[0]["Body"])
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

    def fake_fetch(
        board_url, max_pages=5, proxy_url=None, facets=None, search_text=None, ignored_facets=None
    ):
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

    def fake_fetch(
        board_url, max_pages=5, proxy_url=None, facets=None, search_text=None, ignored_facets=None
    ):
        seen.append(facets)
        # Non-empty, so the empty-result fallback (a retry without facets) is not triggered
        return [
            {
                "url": f"{board_url}/job/1",
                "title": "Data Analyst",
                "location": "Toronto, ON",
                "workplace_type": None,
            }
        ]

    monkeypatch.setattr(handlers, "fetch_board_listings", fake_fetch)
    handlers.discover_handler({}, None)

    assert seen == [facets]


def test_search_text_is_passed_to_fetch_and_splits_a_shared_board(aws_env, monkeypatch):
    workday_url = "https://rbc.wd3.myworkdayjobs.com/en-US/RBCGLOBAL1"
    _add_profile(
        aws_env,
        "sid",
        {"title_keywords": ["data"]},
        {
            "workday": [
                {"name": "RBC", "url": workday_url, "search_text": " engineer "},
                {"name": "RBC", "url": workday_url},
            ]
        },
    )

    seen = []

    def fake_fetch(
        board_url, max_pages=5, proxy_url=None, facets=None, search_text=None, ignored_facets=None
    ):
        seen.append(search_text)
        return []

    monkeypatch.setattr(handlers, "fetch_board_listings", fake_fetch)
    handlers.discover_handler({}, None)

    # Same URL but different search text means two fetches
    assert sorted(seen, key=lambda s: s or "") == [None, " engineer "]


def test_skip_location_keywords_applies_per_board_in_both_stages(aws_env, monkeypatch):
    _add_profile(
        aws_env,
        "sid",
        {"title_keywords": ["data"], "location_keywords": ["toronto"]},
        {
            "greenhouse": [
                # Facets already cover location here, so its keywords must not apply
                {"name": "Acme", "url": ACME_URL, "skip_location_keywords": True},
                {"name": "Globex", "url": GLOBEX_URL},
            ]
        },
    )

    def fake_fetch(
        board_url, max_pages=5, proxy_url=None, facets=None, search_text=None, ignored_facets=None
    ):
        return [
            {
                "url": f"{board_url}/jobs/1",
                "title": "Data Engineer",
                "location": "Vancouver, BC",
                "workplace_type": None,
            }
        ]

    monkeypatch.setattr(handlers, "fetch_board_listings", fake_fetch)

    # Only Acme's posting is queued: Globex still needs a Toronto match
    assert handlers.discover_handler({}, None) == {"enqueued": 1, "errors": []}

    msg = aws_env["sqs"].receive_message(QueueUrl=aws_env["scrape_q"])["Messages"][0]
    body = json.loads(msg["Body"])
    assert body["url"] == f"{ACME_URL}/jobs/1"
    # The relaxed copy travels with the message, so Extract skips the location check too
    assert body["profiles"][0]["location_keywords"] == []


VANCOUVER_JOB = {
    "url": f"{ACME_URL}/jobs/1",
    "title": "Data Engineer",
    "location": "Vancouver, BC",
    "workplace_type": None,
}
TORONTO_JOB = {
    "url": f"{ACME_URL}/jobs/2",
    "title": "Data Analyst",
    "location": "Toronto, ON",
    "workplace_type": None,
}


def _facet_profile(env, **board_extra):
    """A profile that only wants Toronto, watching one board that is entered with board_extra."""
    _add_profile(
        env,
        "sid",
        {"title_keywords": ["data"], "location_keywords": ["toronto"]},
        {"greenhouse": [{"name": "Acme", "url": ACME_URL, **board_extra}]},
    )


def _queued_bodies(env):
    msgs = env["sqs"].receive_message(QueueUrl=env["scrape_q"], MaxNumberOfMessages=10)
    return [json.loads(m["Body"]) for m in msgs.get("Messages", [])]


def test_location_facet_makes_the_api_the_location_filter(aws_env, monkeypatch):
    _facet_profile(aws_env, facets={"locations": ["abc"]})
    monkeypatch.setattr(
        handlers,
        "fetch_board_listings",
        lambda *a, **kw: [VANCOUVER_JOB, TORONTO_JOB],
    )

    # The facet already filtered by place, so location_keywords are not applied
    assert handlers.discover_handler({}, None) == {"enqueued": 2, "errors": []}
    assert all(b["profiles"][0]["location_keywords"] == [] for b in _queued_bodies(aws_env))


def test_a_non_location_facet_still_uses_location_keywords(aws_env, monkeypatch):
    _facet_profile(aws_env, facets={"timeType": ["abc"]})
    monkeypatch.setattr(
        handlers,
        "fetch_board_listings",
        lambda *a, **kw: [VANCOUVER_JOB, TORONTO_JOB],
    )

    assert handlers.discover_handler({}, None) == {"enqueued": 1, "errors": []}
    body = _queued_bodies(aws_env)[0]
    assert body["url"] == TORONTO_JOB["url"]
    assert body["profiles"][0]["location_keywords"] == ["toronto"]


def _fetch_reporting_ignored(ignored_keys, listings):
    """A fake fetch_board_listings for a Workday board that ignored these facet keys."""

    def fake_fetch(
        board_url, max_pages=5, proxy_url=None, facets=None, search_text=None, ignored_facets=None
    ):
        if ignored_facets is not None:
            ignored_facets.extend(ignored_keys)
        return listings

    return fake_fetch


def test_a_facet_key_the_board_ignores_falls_back_to_location_keywords(
    aws_env, monkeypatch, caplog
):
    # RBC: Workday ignored the "Country" facet and returned every posting
    _facet_profile(aws_env, facets={"Country": ["abc"]})
    monkeypatch.setattr(
        handlers, "fetch_board_listings", _fetch_reporting_ignored(["Country"], [VANCOUVER_JOB, TORONTO_JOB])
    )

    with caplog.at_level(logging.WARNING):
        assert handlers.discover_handler({}, None) == {"enqueued": 1, "errors": []}

    body = _queued_bodies(aws_env)[0]
    assert body["url"] == TORONTO_JOB["url"]
    # The keywords travel with the message, so Extract applies them in Stage 2 as well
    assert body["profiles"][0]["location_keywords"] == ["toronto"]
    assert "Country" in caplog.text and "Acme" in caplog.text


def test_an_ignored_facet_key_beats_an_explicit_skip_like_any_failed_facet(aws_env, monkeypatch):
    _facet_profile(aws_env, facets={"Country": ["abc"]}, skip_location_keywords=True)
    monkeypatch.setattr(
        handlers, "fetch_board_listings", _fetch_reporting_ignored(["Country"], [VANCOUVER_JOB, TORONTO_JOB])
    )

    assert handlers.discover_handler({}, None) == {"enqueued": 1, "errors": []}


def test_an_ignored_non_location_key_leaves_a_working_location_facet_in_charge(aws_env, monkeypatch):
    _facet_profile(aws_env, facets={"locations": ["abc"], "jobFamilyGroup": ["typo"]})
    monkeypatch.setattr(
        handlers,
        "fetch_board_listings",
        _fetch_reporting_ignored(["jobFamilyGroup"], [VANCOUVER_JOB, TORONTO_JOB]),
    )

    # The location facet still filters by place, so the keywords stay skipped
    assert handlers.discover_handler({}, None) == {"enqueued": 2, "errors": []}
    assert all(b["profiles"][0]["location_keywords"] == [] for b in _queued_bodies(aws_env))


def test_explicit_skip_false_overrides_the_location_facet(aws_env, monkeypatch):
    _facet_profile(aws_env, facets={"locations": ["abc"]}, skip_location_keywords=False)
    monkeypatch.setattr(
        handlers,
        "fetch_board_listings",
        lambda *a, **kw: [VANCOUVER_JOB, TORONTO_JOB],
    )

    assert handlers.discover_handler({}, None) == {"enqueued": 1, "errors": []}
    assert _queued_bodies(aws_env)[0]["url"] == TORONTO_JOB["url"]


@pytest.mark.parametrize("facet_failure", ["raises", "returns_nothing"])
def test_failed_facets_fall_back_to_location_keywords(aws_env, monkeypatch, facet_failure):
    _facet_profile(aws_env, facets={"locations": ["stale-id"]})
    calls = []

    def fake_fetch(
        board_url, max_pages=5, proxy_url=None, facets=None, search_text=None, ignored_facets=None
    ):
        calls.append(facets)
        if facets:
            if facet_failure == "raises":
                raise RuntimeError("Workday discovery failed")
            return []
        return [VANCOUVER_JOB, TORONTO_JOB]

    monkeypatch.setattr(handlers, "fetch_board_listings", fake_fetch)

    res = handlers.discover_handler({}, None)

    # Facets first, then one retry without them
    assert calls == [{"locations": ["stale-id"]}, None]
    # The unfiltered board is narrowed by location_keywords, in Stage 1 and in the message
    assert res == {"enqueued": 1, "errors": []}
    body = _queued_bodies(aws_env)[0]
    assert body["url"] == TORONTO_JOB["url"]
    assert body["profiles"][0]["location_keywords"] == ["toronto"]


def test_fallback_ignores_an_explicit_skip_because_nothing_filtered_the_location(
    aws_env, monkeypatch
):
    _facet_profile(aws_env, facets={"locations": ["stale-id"]}, skip_location_keywords=True)

    def fake_fetch(
        board_url, max_pages=5, proxy_url=None, facets=None, search_text=None, ignored_facets=None
    ):
        return [] if facets else [VANCOUVER_JOB, TORONTO_JOB]

    monkeypatch.setattr(handlers, "fetch_board_listings", fake_fetch)

    assert handlers.discover_handler({}, None) == {"enqueued": 1, "errors": []}
    assert _queued_bodies(aws_env)[0]["url"] == TORONTO_JOB["url"]


ASHBY_BOARD_URL = "https://jobs.ashbyhq.com/acme"


def test_an_ashby_board_that_matches_nothing_is_not_retried_without_its_facets(aws_env, monkeypatch):
    _facet_profile(aws_env, url=ASHBY_BOARD_URL, facets={"locationId": ["van"], "workplaceType": ["Hybrid"]})
    calls = []

    def fake_fetch(
        board_url, max_pages=5, proxy_url=None, facets=None, search_text=None, ignored_facets=None
    ):
        calls.append(facets)
        return [] if facets else [VANCOUVER_JOB, TORONTO_JOB]

    monkeypatch.setattr(handlers, "fetch_board_listings", fake_fetch)

    # A narrow filter can match nothing for a while. Retrying without it would let every work
    # mode through on the keywords alone, so an empty answer stays empty
    assert handlers.discover_handler({}, None) == {"enqueued": 0, "errors": []}
    assert calls == [{"locationId": ["van"], "workplaceType": ["Hybrid"]}]


def test_an_ashby_location_id_makes_the_board_the_location_filter(aws_env, monkeypatch):
    _facet_profile(aws_env, url=ASHBY_BOARD_URL, facets={"locationId": ["van"]})
    monkeypatch.setattr(handlers, "fetch_board_listings", lambda *a, **kw: [VANCOUVER_JOB, TORONTO_JOB])

    assert handlers.discover_handler({}, None) == {"enqueued": 2, "errors": []}
    assert all(b["profiles"][0]["location_keywords"] == [] for b in _queued_bodies(aws_env))


def test_an_ashby_department_alone_still_uses_location_keywords(aws_env, monkeypatch):
    _facet_profile(aws_env, url=ASHBY_BOARD_URL, facets={"departmentId": ["eng"], "employmentType": ["FullTime"]})
    monkeypatch.setattr(handlers, "fetch_board_listings", lambda *a, **kw: [VANCOUVER_JOB, TORONTO_JOB])

    assert handlers.discover_handler({}, None) == {"enqueued": 1, "errors": []}
    assert _queued_bodies(aws_env)[0]["profiles"][0]["location_keywords"] == ["toronto"]


def test_ashby_location_ids_that_could_not_be_checked_fall_back_to_location_keywords(
    aws_env, monkeypatch, caplog
):
    _facet_profile(aws_env, url=ASHBY_BOARD_URL, facets={"locationId": ["van"]})
    monkeypatch.setattr(
        handlers, "fetch_board_listings", _fetch_reporting_ignored(["locationId"], [VANCOUVER_JOB, TORONTO_JOB])
    )

    with caplog.at_level(logging.WARNING):
        assert handlers.discover_handler({}, None) == {"enqueued": 1, "errors": []}

    assert _queued_bodies(aws_env)[0]["url"] == TORONTO_JOB["url"]
    assert "locationId" in caplog.text and "Acme" in caplog.text


def test_board_is_reported_as_an_error_when_the_retry_fails_too(aws_env, monkeypatch):
    _facet_profile(aws_env, facets={"locations": ["abc"]})
    calls = []

    def fake_fetch(
        board_url, max_pages=5, proxy_url=None, facets=None, search_text=None, ignored_facets=None
    ):
        calls.append(facets)
        raise RuntimeError("down")

    monkeypatch.setattr(handlers, "fetch_board_listings", fake_fetch)

    res = handlers.discover_handler({}, None)

    assert len(calls) == 2
    assert res["enqueued"] == 0
    assert len(res["errors"]) == 1 and res["errors"][0].startswith("Acme")


def test_board_without_facets_is_fetched_once_even_when_empty(aws_env, monkeypatch):
    _facet_profile(aws_env)
    calls = []

    def fake_fetch(
        board_url, max_pages=5, proxy_url=None, facets=None, search_text=None, ignored_facets=None
    ):
        calls.append(facets)
        return []

    monkeypatch.setattr(handlers, "fetch_board_listings", fake_fetch)

    assert handlers.discover_handler({}, None) == {"enqueued": 0, "errors": []}
    assert calls == [None]


def test_discover_skips_inactive_and_broken_profiles(aws_env, monkeypatch):
    # ok: valid config.json and companies.json
    _add_profile(aws_env, "ok", {"title_keywords": ["data"]}, _boards(ACME_URL))
    # off: "active": false in its config.json, so never scraped even though its files are fine
    _add_profile(aws_env, "off", {"title_keywords": ["data"]}, _boards(GLOBEX_URL), active=False)
    # broken: its config.json is invalid JSON
    aws_env["s3"].put_object(Bucket=BUCKET, Key="profiles/broken/config.json", Body=b"{not json")

    board_calls = []

    def fake_fetch(
        board_url, max_pages=5, proxy_url=None, facets=None, search_text=None, ignored_facets=None
    ):
        board_calls.append(board_url)
        return []

    monkeypatch.setattr(handlers, "fetch_board_listings", fake_fetch)

    res = handlers.discover_handler({}, None)

    assert board_calls == [ACME_URL]
    assert res == {"enqueued": 0, "errors": []}


def test_load_profile_config_defaults_to_boards_json_at_the_bucket_root(aws_env):
    _put_json(aws_env["s3"], "profiles/sid/config.json", {"title_keywords": ["data"]})
    _put_json(aws_env["s3"], "boards.json", _boards(ACME_URL))

    cfg = load_profile_config("sid")

    assert cfg["profile_id"] == "sid"
    assert cfg["title_keywords"] == ["data"]
    assert cfg["companies"] == [{"name": "Acme", "url": ACME_URL, "ats": "greenhouse"}]


def test_boards_file_can_live_in_any_folder(aws_env):
    s3 = aws_env["s3"]
    # A leading slash is tolerated; the key is read from the bucket root
    _put_json(s3, "profiles/sid/config.json", {"boards_file": "/shared/tech.json"})
    _put_json(s3, "shared/tech.json", _boards(GLOBEX_URL))
    # The root default and the profile folder's own files must not be picked up instead
    _put_json(s3, "boards.json", _boards(ACME_URL))
    _put_json(s3, "profiles/sid/boards.json", _boards(ACME_URL))

    cfg = load_profile_config("sid")

    assert cfg["companies"] == [{"name": "Globex", "url": GLOBEX_URL, "ats": "greenhouse"}]


def test_a_shared_boards_file_serves_several_profiles(aws_env):
    s3 = aws_env["s3"]
    _put_json(s3, "profiles/sid/config.json", {"title_keywords": ["data"]})
    _put_json(s3, "profiles/family/config.json", {"title_keywords": ["analyst"]})
    _put_json(s3, "boards.json", _boards(ACME_URL))

    assert [c["url"] for c in load_profile_config("sid")["companies"]] == [ACME_URL]
    assert [c["url"] for c in load_profile_config("family")["companies"]] == [ACME_URL]
    # boards.json at the root is not mistaken for a profile folder
    assert sorted(list_profile_ids()) == ["family", "sid"]


def test_list_profile_ids_returns_the_folders_under_profiles(aws_env):
    _add_profile(aws_env, "sid", {}, _boards(ACME_URL))
    _add_profile(aws_env, "healthcare", {}, _boards(GLOBEX_URL))
    # Files that are not profile folders are ignored
    aws_env["s3"].put_object(Bucket=BUCKET, Key="profiles/README.txt", Body=b"hi")
    aws_env["s3"].put_object(Bucket=BUCKET, Key="other/config.json", Body=b"{}")

    assert sorted(list_profile_ids()) == ["healthcare", "sid"]


def test_load_notify_settings_returns_webhook_and_display_name(aws_env):
    _add_profile(
        aws_env, "sid", {"profile_name": "Sid - SWE"}, None, webhook="https://discord.test/webhook/sid"
    )
    _add_profile(aws_env, "off", {}, None, webhook="https://discord.test/webhook/off", active=False)
    _add_profile(aws_env, "nohook", {}, None)

    assert load_notify_settings("sid") == ("https://discord.test/webhook/sid", "Sid - SWE")
    # No profile_name in config.json: the folder name is the label
    assert load_notify_settings("nohook") == (None, "nohook")  # no webhook set
    assert load_notify_settings("off") == (None, "off")  # inactive
    with pytest.raises(ClientError):
        load_notify_settings("ghost")  # no config.json at all


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("2026-12-05", "2026-12-05"),
        ("2026-12-05T08:30:00-05:00", "2026-12-05"),
        (" 2026-12-05T08:30:00Z", "2026-12-05"),
        ("December 5, 2026", None),
        ("", None),
        (None, None),
        (1765000000000, None),
    ],
)
def test_format_posted_date(raw, expected):
    assert format_posted_date(raw) == expected


TODAY = date(2026, 12, 7)
NOV_30_NOON_MS = int(datetime(2026, 11, 30, 12, tzinfo=timezone.utc).timestamp() * 1000)


@pytest.mark.parametrize(
    ("posted", "expected"),
    [
        ("2026-12-07", 0),
        ("2026-12-05T08:30:00Z", 2),
        (" 2026-11-30", 7),
        ("2026-12-05T08:30:00.000+0000", 2),
        # Days are counted on the UTC calendar, wherever the posting was dated
        ("2026-12-06T23:30:00-05:00", 0),  # 04:30 UTC on the 7th
        ("2026-12-07T01:00:00+09:00", 1),  # 16:00 UTC on the 6th
        (NOV_30_NOON_MS, 7),  # Lever's createdAt: epoch milliseconds
        ("2026-12-09", 0),  # dated ahead of us (clock skew)
        ("2026-13-45", None),
        ("December 5, 2026", None),
        ("", None),
        (None, None),
        (True, None),
        ([], None),
    ],
)
def test_days_since(posted, expected):
    assert days_since(posted, today=TODAY) == expected


def test_days_since_counts_from_the_current_utc_date_by_default():
    now = datetime.now(timezone.utc)
    assert days_since(now.isoformat()) == 0
    assert days_since((now - timedelta(days=3)).isoformat()) == 3


@pytest.mark.parametrize(
    ("posted", "expected"),
    [
        ("2026-12-05T08:30:00-05:00", "2026-12-05"),
        (NOV_30_NOON_MS, "2026-11-30"),
        ("soon", None),
        (None, None),
    ],
)
def test_posted_iso_date(posted, expected):
    assert posted_iso_date(posted) == expected


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("Posted Today", 0),
        ("Posted Yesterday", 1),
        ("Posted 3 Days Ago", 3),
        ("Posted 1 Day Ago", 1),
        ("Posted 30+ Days Ago", 30),  # at least this old
        ("Posted recently", None),
        ("", None),
        (None, None),
    ],
)
def test_workday_posted_days(text, expected):
    assert workday_posted_days(text) == expected


@pytest.mark.parametrize(
    ("age_days", "max_age_days", "passes"),
    [
        (0, 7, True),
        (7, 7, True),  # exactly the limit still counts
        (8, 7, False),
        (5, "7", True),  # a number saved as text
        (8, "7", False),
        (None, 7, True),  # no date: never dropped for age
        (100, None, True),  # no limit set
        (100, 0, True),
        (100, -3, True),
        (100, "soon", True),
    ],
)
def test_within_age_window(age_days, max_age_days, passes):
    assert within_age_window(age_days, max_age_days) is passes


def _age_listing(n, days_ago):
    return {
        "url": f"{ACME_URL}/jobs/{n}",
        "title": "Data Analyst",
        "location": "Toronto, ON",
        "workplace_type": None,
        "posted_days_ago": days_ago,
    }


def _age_profile(env, profile_id="sid", **config):
    _add_profile(
        env,
        profile_id,
        {"title_keywords": ["data"], "location_keywords": ["toronto"], **config},
        _boards(ACME_URL),
    )


def test_discover_drops_postings_older_than_max_age_days(aws_env, monkeypatch):
    _age_profile(aws_env, max_age_days=7)
    listings = [_age_listing(1, 0), _age_listing(2, 7), _age_listing(3, 8), _age_listing(4, None)]
    monkeypatch.setattr(handlers, "fetch_board_listings", lambda *a, **kw: listings)

    # 8 days old is out; the one that shows no age goes on to Stage 2, which has its date
    assert handlers.discover_handler({}, None) == {"enqueued": 3, "errors": []}
    queued = _queued_bodies(aws_env)
    assert {b["url"] for b in queued} == {
        f"{ACME_URL}/jobs/1",
        f"{ACME_URL}/jobs/2",
        f"{ACME_URL}/jobs/4",
    }
    # The limit travels with the message for Stage 2
    assert all(b["profiles"][0]["max_age_days"] == 7 for b in queued)


@pytest.mark.parametrize("config", [{}, {"max_age_days": 0}])
def test_discover_keeps_every_age_without_a_limit(aws_env, monkeypatch, config):
    _age_profile(aws_env, **config)
    listings = [_age_listing(1, 0), _age_listing(2, 400), _age_listing(3, None)]
    monkeypatch.setattr(handlers, "fetch_board_listings", lambda *a, **kw: listings)

    assert handlers.discover_handler({}, None) == {"enqueued": 3, "errors": []}


def test_discover_age_limit_is_per_profile(aws_env, monkeypatch):
    _age_profile(aws_env, "sid", max_age_days=7)
    _age_profile(aws_env, "family")  # no limit
    listings = [_age_listing(1, 2), _age_listing(2, 30)]
    monkeypatch.setattr(handlers, "fetch_board_listings", lambda *a, **kw: listings)

    assert handlers.discover_handler({}, None) == {"enqueued": 2, "errors": []}
    watchers = {b["url"]: {p["profile_id"] for p in b["profiles"]} for b in _queued_bodies(aws_env)}
    assert watchers == {
        f"{ACME_URL}/jobs/1": {"sid", "family"},
        f"{ACME_URL}/jobs/2": {"family"},  # too old for sid only
    }


def _extract_posting(env, monkeypatch, posted_date, job_location="Toronto, ON", **watcher_extra):
    """Run Extract for one posting dated posted_date; returns (stored row, alerts queued)."""
    job_url = f"{ACME_URL}/jobs/101"
    watcher = {
        "profile_id": "sid",
        "title_keywords": ["data"],
        "blacklist": [],
        "location_keywords": [],
        "desc_keywords": [],
        "seed_mode": False,
        **watcher_extra,
    }
    monkeypatch.setattr(
        handlers,
        "extract_job",
        lambda url, proxy_url=None, deadline=None: {
            "method": "greenhouse_api",
            "url": url,
            "title": "Data Engineer",
            "location": job_location,
            "posted_date": posted_date,
            "description": "Python every day.",
        },
    )
    body = {"company": "Acme", "url": job_url, "profiles": [watcher]}
    handlers.extract_handler({"Records": [{"messageId": "m1", "body": json.dumps(body)}]}, None)

    row = env["ddb"].Table("jobs-test").get_item(
        Key={"url_hash": hash_url(canonicalize_url(job_url))}
    )["Item"]
    alerts = env["sqs"].receive_message(QueueUrl=env["discord_q"], MaxNumberOfMessages=10)
    return row, alerts.get("Messages", [])


def _iso_days_ago(days):
    return (datetime.now(timezone.utc) - timedelta(days=days)).date().isoformat()


@pytest.mark.parametrize(
    ("days_ago", "alerted"),
    [
        (0, True),
        (7, True),  # exactly the limit still counts
        (8, False),
        (None, True),  # undated postings are kept
        ("sometime last week", True),  # a date we cannot read is the same as none
    ],
)
def test_extract_applies_max_age_days_to_the_posting_date(aws_env, monkeypatch, days_ago, alerted):
    posted = _iso_days_ago(days_ago) if isinstance(days_ago, int) else days_ago

    row, alerts = _extract_posting(aws_env, monkeypatch, posted, max_age_days=7)

    assert len(alerts) == (1 if alerted else 0)
    assert row.get("matched_profiles", set()) == ({"sid"} if alerted else set())
    # An old posting is still recorded as evaluated, so it is never fetched again
    assert row["evaluated_profiles"] == {"sid"}


@pytest.mark.parametrize(
    ("job_location", "alerted"),
    [
        ("TORONTO, Ontario, Canada", True),
        ("PERSIARAN IRC 2, IOI RESORT CITY IOI CITY TOWER ONE:PUTRAJAYA", False),
        ("New York, New York, United States of America", False),
    ],
)
def test_extract_applies_the_location_keywords_the_message_carries(
    aws_env, monkeypatch, job_location, alerted
):
    # A board whose facet was ignored: its keywords travel with the message
    _row, alerts = _extract_posting(
        aws_env, monkeypatch, None, job_location=job_location, location_keywords=["toronto"]
    )

    assert len(alerts) == (1 if alerted else 0)


@pytest.mark.parametrize(
    ("location_keywords", "desc_keywords", "expected"),
    [
        ([], [], ["Title"]),  # the board's own filter did the location work
        (["toronto"], [], ["Title", "Location"]),
        (["toronto"], ["python"], ["Title", "Location", "python"]),
        ([], ["python"], ["Title", "python"]),
    ],
)
def test_alert_reasons_list_only_what_was_checked(
    aws_env, monkeypatch, location_keywords, desc_keywords, expected
):
    _row, alerts = _extract_posting(
        aws_env, monkeypatch, None, location_keywords=location_keywords, desc_keywords=desc_keywords
    )

    assert json.loads(alerts[0]["Body"])["match_reasons"] == expected


def test_embed_matched_field_joins_the_reasons():
    item = {
        "company": "Acme",
        "title": "Data Engineer",
        "location": "Toronto, ON",
        "url": "https://example.com/1",
        "match_reasons": ["Title", "Location", "python"],
    }

    fields = {f["name"]: f["value"] for f in handlers._build_embed(item, "Sid")["fields"]}

    assert fields["Matched"] == "Title, Location, python"


def test_extract_message_queued_before_the_setting_existed_has_no_age_limit(aws_env, monkeypatch):
    # Watchers already in the scrape queue at deploy time carry no max_age_days key
    _row, alerts = _extract_posting(aws_env, monkeypatch, _iso_days_ago(400))

    assert len(alerts) == 1


def test_notify_embed_shows_posted_date_and_profile_name(aws_env, monkeypatch):
    _add_profile(
        aws_env, "sid", {"profile_name": "Sid - SWE"}, None, webhook="https://discord.test/webhook/sid"
    )
    _add_profile(aws_env, "plain", {}, None, webhook="https://discord.test/webhook/plain")

    sent = {}
    monkeypatch.setattr(
        handlers.cffi_requests,
        "post",
        lambda url, json, timeout=10: sent.__setitem__(url, json) or SimpleNamespace(status_code=204),
    )

    def record(msg_id, profile_id, **extra):
        return {
            "messageId": msg_id,
            "body": json.dumps({
                "profile_id": profile_id,
                "url_hash": "hash-1",
                "company": "Acme",
                "title": "Data Engineer",
                "location": "Toronto, ON",
                "url": "https://example.com/1",
                "match_reasons": [],
                **extra,
            }),
        }

    result = handlers.notify_handler(
        {
            "Records": [
                record("m-sid", "sid", posted_date="2026-12-05T08:30:00Z"),
                record("m-plain", "plain"),  # no date, as for alerts queued before this change
            ]
        },
        None,
    )
    assert result == {"batchItemFailures": []}

    sid_embed = sent["https://discord.test/webhook/sid"]["embeds"][0]
    assert sid_embed["footer"] == {"text": "Profile: Sid - SWE"}
    assert {"name": "Posted", "value": "2026-12-05", "inline": True} in sid_embed["fields"]

    plain_embed = sent["https://discord.test/webhook/plain"]["embeds"][0]
    assert plain_embed["footer"] == {"text": "Profile: plain"}
    assert "Posted" not in [f["name"] for f in plain_embed["fields"]]


def test_extract_records_matched_profiles_and_sends_the_posted_date(aws_env, monkeypatch):
    # sid passes every filter but is in seed mode (recorded, not alerted)
    _add_profile(
        aws_env, "sid", {"title_keywords": ["data"], "desc_keywords": ["python"]},
        _boards(ACME_URL), webhook="https://discord.test/webhook/sid", seed_mode=True,
    )
    # family passes the listing filters but not the description filter
    _add_profile(
        aws_env, "family", {"title_keywords": ["data"], "desc_keywords": ["cobol"]},
        _boards(ACME_URL), webhook="https://discord.test/webhook/family",
    )
    # pat passes everything and gets an alert
    _add_profile(
        aws_env, "pat", {"title_keywords": ["data"], "desc_keywords": ["sql"]},
        _boards(ACME_URL), webhook="https://discord.test/webhook/pat",
    )
    job_url = "https://boards.greenhouse.io/acme/jobs/101"

    monkeypatch.setattr(
        handlers,
        "fetch_board_listings",
        lambda board_url, **_kwargs: [
            {"url": job_url, "title": "Data Engineer", "location": "Toronto, ON", "workplace_type": None}
        ],
    )
    monkeypatch.setattr(
        handlers,
        "extract_job",
        lambda url, proxy_url=None, deadline=None: {
            "method": "greenhouse_api",
            "url": url,
            "title": "Data Engineer",
            "location": "Toronto, ON",
            "posted_date": "2026-12-05T08:30:00Z",
            "description": "Python and SQL every day.",
        },
    )

    assert handlers.discover_handler({}, None)["enqueued"] == 1
    sqs = aws_env["sqs"]
    scrape_msg = sqs.receive_message(QueueUrl=aws_env["scrape_q"])["Messages"][0]
    handlers.extract_handler(
        {"Records": [{"messageId": scrape_msg["MessageId"], "body": scrape_msg["Body"]}]}, None
    )

    row = aws_env["ddb"].Table("jobs-test").get_item(
        Key={"url_hash": hash_url(canonicalize_url(job_url))}
    )["Item"]
    assert row["evaluated_profiles"] == {"sid", "family", "pat"}
    assert row["matched_profiles"] == {"sid", "pat"}

    alerts = sqs.receive_message(QueueUrl=aws_env["discord_q"], MaxNumberOfMessages=10)["Messages"]
    assert len(alerts) == 1
    body = json.loads(alerts[0]["Body"])
    assert body["profile_id"] == "pat"
    assert body["posted_date"] == "2026-12-05T08:30:00Z"


def test_evaluation_without_matches_adds_no_matched_profiles(aws_env):
    store = DynamoJobStore()
    url = "https://boards.greenhouse.io/acme/jobs/101"
    key = {"url_hash": hash_url(canonicalize_url(url))}

    store.record_job_evaluation({"url": url, "title": "Data Engineer"}, "Acme", ["sid"], [])

    row = aws_env["ddb"].Table("jobs-test").get_item(Key=key)["Item"]
    assert row["evaluated_profiles"] == {"sid"}
    assert "matched_profiles" not in row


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

    def broken_extract(url, proxy_url=None, deadline=None):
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


def test_extract_handler_passes_a_deadline_from_the_lambda_context(aws_env, monkeypatch):
    seen = []

    def fake_extract(url, proxy_url=None, deadline=None):
        seen.append(deadline)
        raise RuntimeError("stop here, only the deadline argument matters")

    monkeypatch.setattr(handlers, "extract_job", fake_extract)
    record = {
        "messageId": "m1",
        "body": json.dumps(
            {"company": "Acme", "url": "https://boards.greenhouse.io/acme/jobs/101", "profiles": []}
        ),
    }
    context = SimpleNamespace(get_remaining_time_in_millis=lambda: 100_000)

    before = time.monotonic()
    handlers.extract_handler({"Records": [record]}, context)
    handlers.extract_handler({"Records": [record]}, None)

    # 100 s left minus the 10 s safety margin
    assert 90 <= seen[0] - before < 95
    # No context (local runs, tests) means no deadline
    assert seen[1] is None


class _ThrottledDynamo:
    """Stands in for the boto3 resource: every key comes back unprocessed for the first N calls."""

    def __init__(self, table_name, throttled_calls):
        self.table_name = table_name
        self.throttled_calls = throttled_calls
        self.calls = 0

    def batch_get_item(self, RequestItems):
        self.calls += 1
        if self.calls <= self.throttled_calls:
            return {"Responses": {}, "UnprocessedKeys": RequestItems}
        return {"Responses": {self.table_name: [{"url_hash": "h1"}]}, "UnprocessedKeys": {}}


def test_batch_get_backs_off_between_retries_then_succeeds(aws_env, monkeypatch):
    store = DynamoJobStore()
    store.dynamodb = _ThrottledDynamo("jobs-test", throttled_calls=2)
    sleeps = []
    monkeypatch.setattr(db, "time", SimpleNamespace(sleep=sleeps.append))

    assert store._batch_get_jobs(["h1"], "url_hash") == [{"url_hash": "h1"}]

    assert store.dynamodb.calls == 3
    assert len(sleeps) == 2
    assert all(0 < s <= db.BATCH_GET_BACKOFF_CAP_SECONDS for s in sleeps)


def test_batch_get_raises_after_the_retry_cap(aws_env, monkeypatch):
    store = DynamoJobStore()
    store.dynamodb = _ThrottledDynamo("jobs-test", throttled_calls=99)
    monkeypatch.setattr(db, "time", SimpleNamespace(sleep=lambda _seconds: None))

    with pytest.raises(RuntimeError, match="unprocessed"):
        store._batch_get_jobs(["h1"], "url_hash")

    assert store.dynamodb.calls == db.BATCH_GET_MAX_ATTEMPTS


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
