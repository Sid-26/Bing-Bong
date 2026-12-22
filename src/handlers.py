from __future__ import annotations

import json
import logging
import os
import random
import time
from collections import Counter, defaultdict
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlparse

import boto3
from curl_cffi import requests as cffi_requests

from db import DynamoJobStore
from extract import extract_job
from filters import find_keyword_hits, matches_location, matches_title
from http_client import StealthClient
from normalize import fetch_board_listings, is_ashby_board
from profiles import load_active_profiles, load_notify_settings, load_scoring_settings
from scoring import (
    DEFAULT_MAX_PER_DAY,
    DEFAULT_THRESHOLD,
    MAX_DESCRIPTION_CHARS,
    ScorerUnavailable,
    build_score_embed,
    score_posting,
)
from utils import days_since, format_posted_date, utc_now, within_age_window

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

# Extract stops its HTTP work this long before Lambda would kill it, so the except
# block (which marks a posting processed on its last attempt) always gets to run
EXTRACT_DEADLINE_MARGIN_SECONDS = 10.0


def _get_sqs() -> Any:
    return boto3.client("sqs")


def _get_store() -> DynamoJobStore:
    return DynamoJobStore()


# Workday facet keys are tenant-specific (locations, locationCountry, Country, ...), so a
# facet counts as a location filter when its key name contains one of these
_LOCATION_FACET_HINTS = ("location", "country")


def _has_location_facet(comp: dict[str, Any]) -> bool:
    return any(
        hint in str(key).lower() and bool(values)
        for key, values in (comp.get("facets") or {}).items()
        for hint in _LOCATION_FACET_HINTS
    )


def _fetch_listings(comp: dict[str, Any]) -> tuple[list[dict[str, Any]], bool]:
    """
    Fetch one board. Returns (listings, facets_dropped). A board with facets is tried
    with them first (the API filters server-side). If that request fails or returns
    nothing (a stale facet id fails silently that way), it is fetched once more with no
    facets and facets_dropped is True, so the caller falls back to location_keywords.
    A facet key the board does not have is ignored by Workday, which then returns every
    posting: that is logged, and facets_dropped is True unless another location facet
    on the board still works. Ashby reports the same way for a key it has no filter for
    (and for locationId / departmentId when its page data is unavailable). An Ashby board
    that matches nothing is not retried: its filters are exact, and a narrow combination
    (say Hybrid in one city) can match nothing for a while, so dropping them all would let
    through everything the keywords allow.
    """

    def fetch(
        facets: dict[str, Any] | None, ignored: list[str] | None = None
    ) -> list[dict[str, Any]]:
        return fetch_board_listings(
            comp["url"],
            max_pages=comp["max_pages"],
            proxy_url=comp.get("proxy_url"),
            facets=facets,
            search_text=comp.get("search_text"),
            ignored_facets=ignored,
        )

    facets = comp.get("facets")
    if not facets:
        return fetch(None), False
    ignored: list[str] = []
    try:
        listings = fetch(facets, ignored)
        if listings or is_ashby_board(comp["url"]):
            if not listings:
                logger.info("No posting on %s matches its facets right now", comp["name"])
            if not ignored:
                return listings, False
            logger.warning(
                "Facet key(s) %s did not apply on %s (not filters on the board, or the "
                "board's filter data was unavailable); location keywords apply unless a "
                "working location facet remains",
                ignored,
                comp["name"],
            )
            working = {**comp, "facets": {k: v for k, v in facets.items() if k not in ignored}}
            return listings, not _has_location_facet(working)
        logger.warning(
            "Facets returned no postings for %s; retrying without them", comp["name"]
        )
    except Exception as exc:
        logger.warning(
            "Facet request failed for %s (%s); retrying without facets", comp["name"], exc
        )
    return fetch(None), True


def discover_handler(event: dict[str, Any], _context: Any) -> dict[str, Any]:
    """
    Triggered by EventBridge Scheduler (active profiles, their search settings and
    boards all read from S3) or by a local/console test event supporting
    optional overrides:
    {"profiles": [...], "companies": ["RBC", "Bell"], "max_pages": 2, "seed_mode": true}
    Each profile in "profiles" must carry its own "companies" list of board entries.

    Optional per-board settings in a boards file entry:
      facets: Workday appliedFacets, e.g. {"locations": ["<id>"]}. Keys are tenant-specific.
        Ashby takes locationId, departmentId, employmentType and workplaceType.
      search_text: Workday's free-text search (use separate entries for separate terms)
      skip_location_keywords: overrides the location rule below
      max_pages: pages of 20 postings to fetch

    Location: the board's own filtering comes first. When the facets include a location
    facet the API has already filtered by place, so the profile's location_keywords are
    not applied to that board (Stage 1 or Stage 2). With no facets, or none for location,
    the keywords apply. If the facet request fails or returns nothing, the board is
    fetched without facets and the keywords apply after all (an Ashby board that matches
    nothing stays empty instead, see _fetch_listings). An explicit
    skip_location_keywords true/false on the entry overrides the auto rule (a board
    that fell back to no facets always uses the keywords). A facet key the board does
    not have counts the same way: Workday ignores it and returns every posting, so the
    keywords apply (and a warning names the key), unless another location facet on that
    board still works.

    Age: a profile's max_age_days drops postings older than that. Stage 1 uses the age the
    board's list shows (Workday, Greenhouse, Lever) and Stage 2 the posting's own date.
    Postings with no date pass. Postings dropped at Stage 1 are not recorded.
    """
    sqs = _get_sqs()
    store = _get_store()
    scrape_queue_url = os.environ["SCRAPE_QUEUE_URL"]
    max_delay = int(os.environ.get("SQS_MAX_DELAY_SECONDS", "90"))
    default_max_pages = int(os.environ.get("DEFAULT_MAX_PAGES", "2"))

    profiles = event.get("profiles") or load_active_profiles()
    only_companies = {n.strip().lower() for n in (event.get("companies") or [])}

    # Group watching profiles by board URL so shared boards are fetched once
    company_groups: dict[str, dict[str, Any]] = {}
    for prof in profiles:
        seed_mode = (
            bool(event["seed_mode"])
            if "seed_mode" in event
            else bool(prof.get("seed_mode", False))
        )
        watcher = {
            "profile_id": prof["profile_id"],
            "title_keywords": prof.get("title_keywords", []),
            "blacklist": prof.get("blacklist", []),
            "location_keywords": prof.get("location_keywords", []),
            "desc_keywords": prof.get("desc_keywords", []),
            "max_age_days": prof.get("max_age_days"),
            "seed_mode": seed_mode,
            # Tells Extract to queue this profile's matches for the LLM scorer
            "scoring": bool((prof.get("scoring") or {}).get("enabled")),
        }

        for entry in prof.get("companies", []):
            if not entry.get("name") or not entry.get("url"):
                logger.warning(
                    "Skipping company entry without name/url for profile %s: %s",
                    prof["profile_id"],
                    entry,
                )
                continue
            if only_companies and entry["name"].strip().lower() not in only_companies:
                continue

            comp = dict(entry)
            # Pages to fetch (event override > company config > env default)
            comp["max_pages"] = int(
                event.get("max_pages") or comp.get("max_pages") or default_max_pages
            )

            # Boards that differ in facets or search text are different fetches
            key = json.dumps(
                [
                    comp["url"].strip().lower(),
                    comp.get("facets") or {},
                    (comp.get("search_text") or "").strip().lower(),
                ],
                sort_keys=True,
            )
            group = company_groups.setdefault(key, {"company": comp, "watchers": []})
            group["company"]["max_pages"] = max(
                int(group["company"]["max_pages"]),
                comp["max_pages"],
            )

            # Explicit flag wins; otherwise a location facet means the API already filtered
            if "skip_location_keywords" in comp:
                skip_location = bool(comp["skip_location_keywords"])
            else:
                skip_location = _has_location_facet(comp)
            group["watchers"].append((watcher, skip_location))

    enqueued = 0
    errors: list[str] = []

    for group in company_groups.values():
        comp = group["company"]
        try:
            listings, facets_dropped = _fetch_listings(comp)
        except Exception as exc:
            logger.exception("Board discovery failed for %s: %s", comp["name"], exc)
            errors.append(f"{comp['name']}: {exc}")
            continue

        # With no location keywords matches_location passes everything, and this copy
        # travels in the SQS message, so Extract's Stage 2 skips location as well
        board_watchers = [
            {**watcher, "location_keywords": []}
            if skip_location and not facets_dropped
            else watcher
            for watcher, skip_location in group["watchers"]
        ]

        url_to_watchers: dict[str, dict[str, dict[str, Any]]] = defaultdict(dict)
        for item in listings:
            item_url = item.get("url")
            if not item_url:
                continue
            for watcher in board_watchers:
                # Too old for this profile; listings that show no age pass to Stage 2
                if not within_age_window(item.get("posted_days_ago"), watcher["max_age_days"]):
                    continue
                if not matches_title(
                    item.get("title"),
                    watcher["title_keywords"],
                    watcher["blacklist"],
                ):
                    continue
                if not matches_location(
                    item.get("location"),
                    item.get("workplace_type"),
                    watcher["location_keywords"],
                    allow_missing=True,
                ):
                    continue
                url_to_watchers[item_url][watcher["profile_id"]] = watcher

        pending_ids = store.filter_pending_urls(
            {u: list(wmap.keys()) for u, wmap in url_to_watchers.items()},
            touch_existing=False,
        )

        pending_items = list(pending_ids.items())
        for i in range(0, len(pending_items), 10):
            entries = [
                {
                    "Id": str(idx),
                    "DelaySeconds": random.randint(0, min(900, max_delay)),
                    "MessageBody": json.dumps(
                        {
                            "company": comp["name"],
                            "url": url,
                            "profiles": [url_to_watchers[url][pid] for pid in pids],
                        }
                    ),
                }
                for idx, (url, pids) in enumerate(pending_items[i : i + 10])
            ]
            resp = sqs.send_message_batch(QueueUrl=scrape_queue_url, Entries=entries)
            failed = resp.get("Failed") or []
            if failed:
                logger.error("SQS batch partial failure for %s: %s", comp["name"], failed)
                errors.append(f"{comp['name']}: {len(failed)} SQS enqueue failures")
            enqueued += len(entries) - len(failed)

    return {"enqueued": enqueued, "errors": errors}


def _match_profile(prof: dict[str, Any], job: dict[str, Any], blob: str) -> list[str] | None:
    """
    Stage 2 filters for one profile (posting age, title, location, description keywords).
    Returns the description keyword hits when the job passes all of them, otherwise None.
    A posting with no readable date passes the age check.
    """
    if not within_age_window(days_since(job.get("posted_date")), prof.get("max_age_days")):
        return None

    if not matches_title(
        job.get("title"),
        prof.get("title_keywords"),
        prof.get("blacklist"),
    ):
        return None

    if not matches_location(
        job.get("location"),
        job.get("workplace_type"),
        prof.get("location_keywords"),
        allow_missing=False,
    ):
        return None

    desc_kws = prof.get("desc_keywords") or []
    hits = find_keyword_hits(blob, desc_kws)
    if desc_kws and not hits:
        return None
    return hits


def _match_reasons(prof: dict[str, Any], hits: list[str]) -> list[str]:
    """What this alert was actually checked on: the title, the location only when location
    keywords were applied to the board (not when the board's own filter did that job),
    then the description keyword hits."""
    return ["Title", *(["Location"] if prof.get("location_keywords") else []), *hits]


def _build_embed(item: dict[str, Any], profile_name: str) -> dict[str, Any]:
    """One Discord embed per alert: linked title, Location, Matched, Posted (when known), profile footer."""
    fields = [
        {"name": "Location", "value": item["location"][:250], "inline": True},
        {
            "name": "Matched",
            "value": (", ".join(item["match_reasons"]) or "Title + Location")[:200],
            "inline": True,
        },
    ]
    posted = format_posted_date(item.get("posted_date"))
    if posted:
        fields.append({"name": "Posted", "value": posted, "inline": True})

    return {
        "title": f"{item['company']} - {item['title']}"[:250],
        "url": item["url"],
        "color": 5793266,
        "fields": fields,
        "footer": {"text": f"Profile: {profile_name}"[:200]},
    }


def _queue_for_scoring(
    sqs: Any, job: dict[str, Any], company: str, url_hash: str, profiles: list[dict[str, Any]]
) -> None:
    """
    Save the description once to the postings bucket and queue one scoring message per
    profile. The message carries what the scored alert shows, plus the description's key.
    A posting without a description is not scored: there is nothing to judge it on.
    """
    description = (job.get("description") or "").strip()[:MAX_DESCRIPTION_CHARS]
    if not description:
        logger.warning("Not scoring %s: the posting has no description", job["url"])
        return

    description_key = f"descriptions/{url_hash}.txt"
    boto3.client("s3").put_object(
        Bucket=os.environ["POSTINGS_BUCKET"],
        Key=description_key,
        Body=description.encode("utf-8"),
        ContentType="text/plain; charset=utf-8",
    )
    for prof in profiles:
        sqs.send_message(
            QueueUrl=os.environ["SCORE_QUEUE_URL"],
            MessageBody=json.dumps(
                {
                    "profile_id": prof["profile_id"],
                    "url_hash": url_hash,
                    "company": company,
                    "title": job.get("title") or "Untitled Role",
                    "location": job.get("location") or job.get("workplace_type") or "Unspecified",
                    "workplace_type": job.get("workplace_type"),
                    "url": job["url"],
                    "posted_date": job.get("posted_date"),
                    "description_key": description_key,
                }
            ),
        )


def extract_handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    """Triggered by ScrapeJobsQueue (SQS, BatchSize 1)."""
    sqs = _get_sqs()
    store = _get_store()
    discord_queue_url = os.environ["DISCORD_QUEUE_URL"]
    failures = []

    # Absolute time.monotonic() deadline for the HTTP calls; no context (local runs) = none
    deadline = None
    if context is not None:
        remaining_s = context.get_remaining_time_in_millis() / 1000
        deadline = time.monotonic() + remaining_s - EXTRACT_DEADLINE_MARGIN_SECONDS

    for record in event.get("Records", []):
        try:
            msg = json.loads(record["body"])
            job = extract_job(msg["url"], deadline=deadline)
            profiles = msg.get("profiles", [])

            blob = f"{job.get('title') or ''}\n{job.get('description') or ''}"

            # Profiles that pass all of their filters, with their description keyword hits
            matches: list[tuple[dict[str, Any], list[str]]] = []
            for prof in profiles:
                hits = _match_profile(prof, job, blob)
                if hits is not None:
                    matches.append((prof, hits))

            url_hash = store.record_job_evaluation(
                job=job,
                company=msg["company"],
                evaluated_profile_ids=[p["profile_id"] for p in profiles],
                matched_profile_ids=[p["profile_id"] for p, _ in matches],
            )

            for prof, hits in matches:
                if prof.get("seed_mode"):
                    continue
                sqs.send_message(
                    QueueUrl=discord_queue_url,
                    MessageBody=json.dumps(
                        {
                            "profile_id": prof["profile_id"],
                            "url_hash": url_hash,
                            "company": msg["company"],
                            "title": job.get("title") or "Untitled Role",
                            "location": job.get("location") or job.get("workplace_type") or "Unspecified",
                            "url": job["url"],
                            "posted_date": job.get("posted_date"),
                            "match_reasons": _match_reasons(prof, hits),
                        }
                    ),
                )

            # Scoring is extra: a failure here is logged and never fails the extraction
            scoring_profiles = [p for p, _ in matches if p.get("scoring") and not p.get("seed_mode")]
            if scoring_profiles:
                try:
                    _queue_for_scoring(sqs, job, msg["company"], url_hash, scoring_profiles)
                except Exception as exc:
                    logger.exception("Could not queue %s for scoring: %s", job["url"], exc)
        except Exception as exc:
            logger.exception("Extraction failed for record %s: %s", record["messageId"], exc)
            failures.append({"itemIdentifier": record["messageId"]})
            # On the last delivery attempt mark the posting processed (is_active = False)
            # so it is never retried. Earlier attempts are simply retried by SQS.
            max_receives = int(os.environ.get("SCRAPE_MAX_RECEIVE_COUNT", "3"))
            receive_count = int(record.get("attributes", {}).get("ApproximateReceiveCount", 1))
            if receive_count >= max_receives:
                try:
                    store.record_extract_failure(json.loads(record["body"])["url"])
                except Exception as rec_exc:
                    logger.exception(
                        "Could not record extract failure for record %s: %s",
                        record["messageId"],
                        rec_exc,
                    )

    return {"batchItemFailures": failures}


def notify_handler(event: dict[str, Any], _context: Any) -> dict[str, Any]:
    """Triggered by DiscordNotifyQueue (BatchSize=10, BatchWindow=30s)."""
    records = event.get("Records", [])
    if not records:
        return {"batchItemFailures": []}

    store = _get_store()
    grouped: dict[str, list[tuple[str, dict[str, Any]]]] = defaultdict(list)

    for r in records:
        body = json.loads(r["body"])
        grouped[body["profile_id"]].append((r["messageId"], body))

    # One lookup for the whole batch: which (posting, profile) alerts already went out
    all_hashes = {body["url_hash"] for entries in grouped.values() for _, body in entries}
    notified = store.get_notified_profiles(all_hashes)

    failures = []
    for profile_id, entries in grouped.items():
        try:
            webhook_url, profile_name = load_notify_settings(profile_id)
        except Exception as exc:
            # Missing or unreadable config may be temporary: fail these messages so SQS retries
            logger.exception("Could not read config for profile %s: %s", profile_id, exc)
            failures.extend({"itemIdentifier": msg_id} for msg_id, _ in entries)
            continue
        if not webhook_url:
            logger.warning("No webhook for profile %s (inactive or not set)", profile_id)
            continue

        # Drop alerts already sent (SQS can redeliver) and repeats within this batch.
        # Skipped messages are acknowledged without posting.
        seen: set[str] = set()
        fresh: list[tuple[str, dict[str, Any]]] = []
        for msg_id, item in entries:
            url_hash = item["url_hash"]
            if profile_id in notified.get(url_hash, set()) or url_hash in seen:
                continue
            seen.add(url_hash)
            fresh.append((msg_id, item))
        entries = fresh

        for i in range(0, len(entries), 10):
            batch = entries[i : i + 10]
            embeds = [_build_embed(item, profile_name) for _, item in batch]

            try:
                resp = cffi_requests.post(webhook_url, json={"embeds": embeds}, timeout=10)
                ok = resp.status_code in (200, 204)
            except Exception as exc:
                logger.exception("Discord webhook failed for %s: %s", profile_id, exc)
                ok = False

            if not ok:
                failures.extend({"itemIdentifier": msg_id} for msg_id, _ in batch)
                continue

            try:
                store.mark_profile_notified([item["url_hash"] for _, item in batch], profile_id)
            except Exception as exc:
                # Discord already received these; failing the SQS messages would re-send them
                logger.exception("Failed to mark notified for %s: %s", profile_id, exc)

    return {"batchItemFailures": failures}


def cleanup_handler(event: dict[str, Any], _context: Any) -> dict[str, Any]:
    """
    Triggered daily by EventBridge Scheduler. Deletes rows marked inactive
    (is_active = False) once they were first seen more than DELETE_AFTER_DAYS ago.
    Rows still waiting for the cron job (is_active = True) are never deleted.
    """
    store = _get_store()
    days = int(os.environ.get("DELETE_AFTER_DAYS", "14"))
    max_deletes = int(os.environ.get("CLEANUP_MAX_DELETES", "500"))

    deleted = store.delete_inactive_older_than(days, max_deletes=max_deletes)
    logger.info("Cleanup deleted %d inactive rows first seen over %d days ago", deleted, days)
    return {"deleted": deleted}


# The scorer stops taking new messages this long before Lambda would stop it
SCORE_DEADLINE_MARGIN_SECONDS = 30.0
# A message whose profile is over its daily cap (or has no resumes yet) is put back with
# this delay, as a new message, so waiting never counts towards the dead-letter limit
SCORE_DEFER_SECONDS = 900


def _gemini_api_key() -> str:
    """The Gemini API key, from the SSM SecureString named by GEMINI_API_KEY_PARAM."""
    name = os.environ["GEMINI_API_KEY_PARAM"]
    try:
        param = boto3.client("ssm").get_parameter(Name=name, WithDecryption=True)
    except Exception as exc:
        raise ScorerUnavailable(
            f"Cannot read the Gemini API key from SSM parameter {name} ({exc.__class__.__name__})"
        ) from exc
    return param["Parameter"]["Value"]


def _score_dry_run(event: dict[str, Any], deadline: float | None) -> dict[str, Any]:
    """Score one posting URL for one profile and return the result. Writes and posts nothing."""
    settings = load_scoring_settings(event["profile_id"])
    job = extract_job(event["url"], deadline=deadline)
    posting = {
        "company": event.get("company") or urlparse(event["url"]).netloc,
        "title": job.get("title"),
        "location": job.get("location"),
        "workplace_type": job.get("workplace_type"),
        "description": job.get("description"),
    }
    with StealthClient(deadline=deadline) as client:
        result = score_posting(settings, posting, _gemini_api_key(), client, model=event.get("model"))
    result = {"url": event["url"], "title": job.get("title"), "location": job.get("location"), **result}
    # Logged too, so an asynchronous invoke can read the result from the logs
    logger.info("Dry run result: %s", json.dumps(result))
    return result


def score_handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    """
    Triggered every 15 minutes by EventBridge Scheduler. Takes messages from ScoreQueue one
    at a time (up to SCORE_MAX_PER_RUN), scores each posting against the profile's resumes,
    saves the score on the job row and posts it to the profile's scoring webhook when it
    reaches the threshold. The regular alerts are not involved.

    A message is deleted once it is done. It stays in the queue (and is retried by a later
    run, then dead-lettered after 3 receives) when its scoring or its Discord post fails. A
    saved score is reused on a retry, so Gemini is not asked twice. When Gemini or its key
    is unavailable the run stops at once and leaves the message for the next run.

    By hand: {"dry_run": true, "profile_id": "sid", "url": "<posting url>", "model": "<optional>"}
    scores one posting and returns the result without writing or posting anything.
    """
    deadline = None
    if context is not None:
        deadline = (
            time.monotonic()
            + context.get_remaining_time_in_millis() / 1000
            - SCORE_DEADLINE_MARGIN_SECONDS
        )
    if event.get("dry_run"):
        return _score_dry_run(event, deadline)

    sqs = _get_sqs()
    store = _get_store()
    s3 = boto3.client("s3")
    queue_url = os.environ["SCORE_QUEUE_URL"]
    bucket = os.environ["POSTINGS_BUCKET"]
    max_per_run = int(os.environ.get("SCORE_MAX_PER_RUN", "10"))
    spacing = float(os.environ.get("SCORE_SPACING_SECONDS", "4"))
    today = datetime.now(timezone.utc).date().isoformat()

    settings_cache: dict[str, dict[str, Any]] = {}
    api_key: str | None = None
    last_call = 0.0
    seen: set[str] = set()
    stats: Counter[str] = Counter()

    def defer(msg: dict[str, Any], reason: str, level: int = logging.INFO) -> None:
        sqs.send_message(QueueUrl=queue_url, MessageBody=msg["Body"], DelaySeconds=SCORE_DEFER_SECONDS)
        sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=msg["ReceiptHandle"])
        logger.log(level, "Deferred a scoring message: %s", reason)
        stats["deferred"] += 1

    def before_gemini_call(profile_id: str) -> None:
        """Space Gemini requests SCORE_SPACING_SECONDS apart and count each against the cap."""
        nonlocal last_call
        wait = spacing - (time.monotonic() - last_call)
        if last_call and wait > 0:
            time.sleep(wait)
        last_call = time.monotonic()
        store.use_score_quota(profile_id, today)

    with StealthClient(deadline=deadline) as client:
        for _ in range(max_per_run):
            if deadline is not None and time.monotonic() >= deadline:
                break
            messages = sqs.receive_message(
                QueueUrl=queue_url, MaxNumberOfMessages=1, WaitTimeSeconds=0
            ).get("Messages") or []
            if not messages or messages[0]["MessageId"] in seen:
                break  # empty, or only messages that already failed in this run are left
            msg = messages[0]
            seen.add(msg["MessageId"])
            body: dict[str, Any] = {}
            pid = None

            try:
                body = json.loads(msg["Body"])
                pid, url_hash = body["profile_id"], body["url_hash"]
                if pid not in settings_cache:
                    settings_cache[pid] = load_scoring_settings(pid)
                settings = settings_cache[pid]
                if not settings.get("active", True) or not settings.get("enabled"):
                    sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=msg["ReceiptHandle"])
                    stats["skipped"] += 1
                    continue

                saved, notified = store.get_score_state(url_hash, pid)
                if notified:
                    sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=msg["ReceiptHandle"])
                    stats["skipped"] += 1
                    continue

                if saved is None:
                    if not settings.get("resumes"):
                        defer(msg, f"profile {pid} has no resumes in S3", logging.WARNING)
                        continue
                    cap = int(settings.get("max_per_day", DEFAULT_MAX_PER_DAY))
                    if store.score_quota_used(pid, today) >= cap:
                        defer(msg, f"profile {pid} reached its daily cap of {cap}")
                        continue

                    description = s3.get_object(Bucket=bucket, Key=body["description_key"])["Body"].read()
                    if api_key is None:
                        api_key = _gemini_api_key()
                    result = score_posting(
                        settings,
                        {**body, "description": description.decode("utf-8", errors="replace")},
                        api_key,
                        client,
                        on_call=lambda: before_gemini_call(pid),
                    )
                    saved = {**result, "scored_at": utc_now()}
                    store.save_score(url_hash, pid, saved)
                    stats["scored"] += 1

                if saved["total"] >= int(settings.get("threshold", DEFAULT_THRESHOLD)):
                    webhook = settings.get("webhook_url")
                    if not webhook:
                        logger.warning("Profile %s has no scoring webhook_url; not posting", pid)
                    else:
                        embed = build_score_embed(body, saved, settings["profile_name"])
                        resp = cffi_requests.post(webhook, json={"embeds": [embed]}, timeout=10)
                        if resp.status_code not in (200, 204):
                            raise RuntimeError(f"Discord returned HTTP {resp.status_code}")
                        store.mark_score_notified(url_hash, pid)
                        stats["posted"] += 1

                sqs.delete_message(QueueUrl=queue_url, ReceiptHandle=msg["ReceiptHandle"])
            except ScorerUnavailable as exc:
                # Nothing is wrong with this posting: put it back without using up a retry
                logger.error("Scoring stopped for this run: %s", exc)
                defer(msg, "the scorer is unavailable")
                stats["stopped"] += 1
                break
            except Exception as exc:
                # ScoringError (an unusable answer twice), an unreadable config or description,
                # or a failed Discord post: the message stays, and SQS dead-letters it after
                # 3 receives
                logger.exception("Scoring failed for %s (profile %s): %s", body.get("url"), pid, exc)
                stats["failed"] += 1

    logger.info("Scorer run: %s", dict(stats))
    return dict(stats)
