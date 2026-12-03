from __future__ import annotations

import json
import logging
import os
import random
from collections import defaultdict
from typing import Any

import boto3
from curl_cffi import requests as cffi_requests

from data import DynamoJobStore
from extract import extract_job
from filters import find_keyword_hits, matches_location, matches_title
from normalize import fetch_board_listings

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)


def _get_sqs() -> Any:
    return boto3.client("sqs")


def _get_store() -> DynamoJobStore:
    return DynamoJobStore()


def discover_handler(event: dict[str, Any], _context: Any) -> dict[str, Any]:
    """
    Triggered by EventBridge Scheduler (reads active profiles from DynamoDB)
    or by a local test event passing {"profiles": [...]}.
    """
    sqs = _get_sqs()
    store = _get_store()
    scrape_queue_url = os.environ["SCRAPE_QUEUE_URL"]
    max_delay = int(os.environ.get("SQS_MAX_DELAY_SECONDS", "300"))

    profiles = event.get("profiles") or store.load_active_profiles()

    # Group watching profiles by unique board URL so shared boards are fetched once
    board_groups: dict[str, dict[str, Any]] = {}
    for prof in profiles:
        for board in prof.get("boards", []):
            url = board["url"]
            group = board_groups.setdefault(
                url,
                {
                    "company": board["company"],
                    "url": url,
                    "max_pages": int(board.get("max_pages", 5)),
                    "proxy_url": board.get("proxy_url"),
                    "watchers": [],
                },
            )
            group["max_pages"] = max(group["max_pages"], int(board.get("max_pages", 5)))
            group["watchers"].append(
                {
                    "profile_id": prof["profile_id"],
                    "title_keywords": board.get("title_keywords", prof.get("title_keywords", [])),
                    "seniority_flags": board.get("seniority_flags", prof.get("seniority_flags", [])),
                    "location_keywords": board.get("location_keywords", prof.get("location_keywords", [])),
                    "desc_keywords": board.get("desc_keywords", prof.get("desc_keywords", [])),
                    "seed_mode": bool(board.get("seed_mode", False)),
                }
            )

    enqueued = 0
    errors: list[str] = []

    for group in board_groups.values():
        try:
            listings = fetch_board_listings(
                board_url=group["url"],
                max_pages=group["max_pages"],
                proxy_url=group["proxy_url"],
            )
        except Exception as exc:
            logger.exception("Board discovery failed for %s: %s", group["url"], exc)
            errors.append(f"{group['company']}: {exc}")
            continue

        url_to_watchers: dict[str, dict[str, dict[str, Any]]] = defaultdict(dict)
        for item in listings:
            item_url = item.get("url")
            if not item_url:
                continue
            for watcher in group["watchers"]:
                if not matches_title(
                    item.get("title"),
                    watcher["title_keywords"],
                    watcher["seniority_flags"],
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
            {u: list(wmap.keys()) for u, wmap in url_to_watchers.items()}
        )

        pending_items = list(pending_ids.items())
        for i in range(0, len(pending_items), 10):
            entries = [
                {
                    "Id": str(idx),
                    "DelaySeconds": random.randint(0, min(900, max_delay)),
                    "MessageBody": json.dumps(
                        {
                            "company": group["company"],
                            "url": url,
                            "proxy_url": group["proxy_url"],
                            "profiles": [url_to_watchers[url][pid] for pid in pids],
                        }
                    ),
                }
                for idx, (url, pids) in enumerate(pending_items[i : i + 10])
            ]
            sqs.send_message_batch(QueueUrl=scrape_queue_url, Entries=entries)
            enqueued += len(entries)

    return {"enqueued": enqueued, "errors": errors}


def extract_handler(event: dict[str, Any], _context: Any) -> dict[str, Any]:
    """Triggered by scrape-jobs-queue (SQS)."""
    sqs = _get_sqs()
    store = _get_store()
    discord_queue_url = os.environ["DISCORD_QUEUE_URL"]
    failures = []

    for record in event.get("Records", []):
        try:
            msg = json.loads(record["body"])
            job = extract_job(msg["url"], proxy_url=msg.get("proxy_url"))
            profiles = msg.get("profiles", [])

            url_hash = store.record_job_evaluation(
                job=job,
                company=msg["company"],
                evaluated_profile_ids=[p["profile_id"] for p in profiles],
            )

            blob = f"{job.get('title') or ''}\n{job.get('description') or ''}"

            for prof in profiles:
                if not matches_title(
                    job.get("title"),
                    prof.get("title_keywords"),
                    prof.get("seniority_flags"),
                ):
                    continue

                if not matches_location(
                    job.get("location"),
                    job.get("workplace_type"),
                    prof.get("location_keywords"),
                    allow_missing=False,
                ):
                    continue

                desc_kws = prof.get("desc_keywords") or []
                hits = find_keyword_hits(blob, desc_kws)
                if desc_kws and not hits:
                    continue

                if not prof.get("seed_mode"):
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
                                "match_reasons": hits,
                            }
                        ),
                    )
        except Exception as exc:
            logger.exception("Extraction failed for record %s: %s", record["messageId"], exc)
            failures.append({"itemIdentifier": record["messageId"]})

    return {"batchItemFailures": failures}


def notify_handler(event: dict[str, Any], _context: Any) -> dict[str, Any]:
    """Triggered by discord-notify-queue (BatchSize=10, BatchWindow=30s)."""
    records = event.get("Records", [])
    if not records:
        return {"batchItemFailures": []}

    store = _get_store()
    webhooks = store.get_profile_webhooks()
    grouped: dict[str, list[tuple[str, dict[str, Any]]]] = defaultdict(list)

    for r in records:
        body = json.loads(r["body"])
        grouped[body["profile_id"]].append((r["messageId"], body))

    failures = []
    for profile_id, entries in grouped.items():
        webhook_url = webhooks.get(profile_id)
        if not webhook_url:
            logger.warning("No webhook configured for profile %s", profile_id)
            continue

        batch = entries[:10]
        embeds = [
            {
                "title": f"{item['company']} - {item['title']}"[:256],
                "url": item["url"],
                "color": 5793266,
                "fields": [
                    {"name": "Location", "value": item["location"][:1024], "inline": True},
                    {
                        "name": "Matched",
                        "value": (", ".join(item["match_reasons"]) or "Title + Location")[:1024],
                        "inline": True,
                    },
                ],
            }
            for _, item in batch
        ]

        resp = cffi_requests.post(webhook_url, json={"embeds": embeds}, timeout=10)
        if resp.status_code not in (200, 204):
            failures.extend({"itemIdentifier": msg_id} for msg_id, _ in batch)
            continue

        store.mark_profile_notified([item["url_hash"] for _, item in batch], profile_id)

    return {"batchItemFailures": failures}