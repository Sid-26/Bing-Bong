from __future__ import annotations

import json
import logging
import os
import random
from collections import defaultdict
from typing import Any

import boto3
from curl_cffi import requests as cffi_requests

from db import DynamoJobStore
from extract import extract_job
from filters import find_keyword_hits, matches_location, matches_title
from normalize import fetch_board_listings
from profiles import load_profile_config

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)


def _get_sqs() -> Any:
    return boto3.client("sqs")


def _get_store() -> DynamoJobStore:
    return DynamoJobStore()


def _load_profiles(store: DynamoJobStore) -> list[dict[str, Any]]:
    """
    Active profiles from DynamoDB (webhook, active, seed_mode) merged with their
    S3 search settings (keywords, locations, titles, boards). Dynamo fields win on
    conflicts. A profile with missing or invalid S3 files is skipped and logged so
    one bad profile cannot stop the others.
    """
    profiles: list[dict[str, Any]] = []
    for row in store.load_active_profiles():
        try:
            config = load_profile_config(row["profile_id"])
        except Exception as exc:
            logger.exception(
                "Skipping profile %s: bad or missing S3 config: %s", row["profile_id"], exc
            )
            continue
        profiles.append({**config, **row})
    return profiles


def discover_handler(event: dict[str, Any], _context: Any) -> dict[str, Any]:
    """
    Triggered by EventBridge Scheduler (active profiles from DynamoDB, their search
    settings and boards from S3) or by a local/console test event supporting
    optional overrides:
    {"profiles": [...], "companies": ["RBC", "Bell"], "max_pages": 2, "seed_mode": true}
    Each profile in "profiles" must carry its own "companies" list of board entries.
    """
    sqs = _get_sqs()
    store = _get_store()
    scrape_queue_url = os.environ["SCRAPE_QUEUE_URL"]
    max_delay = int(os.environ.get("SQS_MAX_DELAY_SECONDS", "90"))
    default_max_pages = int(os.environ.get("DEFAULT_MAX_PAGES", "2"))

    profiles = event.get("profiles") or _load_profiles(store)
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
            "seniority_flags": prof.get("seniority_flags", []),
            "location_keywords": prof.get("location_keywords", []),
            "desc_keywords": prof.get("desc_keywords", []),
            "seed_mode": seed_mode,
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

            key = json.dumps(
                [comp["url"].strip().lower(), comp.get("facets") or {}],
                sort_keys=True,
            )
            group = company_groups.setdefault(key, {"company": comp, "watchers": []})
            group["company"]["max_pages"] = max(
                int(group["company"]["max_pages"]),
                comp["max_pages"],
            )
            group["watchers"].append(watcher)

    enqueued = 0
    errors: list[str] = []

    for group in company_groups.values():
        comp = group["company"]
        try:
            listings = fetch_board_listings(
                comp["url"],
                max_pages=comp["max_pages"],
                proxy_url=comp.get("proxy_url"),
                facets=comp.get("facets"),
            )
        except Exception as exc:
            logger.exception("Board discovery failed for %s: %s", comp["name"], exc)
            errors.append(f"{comp['name']}: {exc}")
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
                            "proxy_url": comp.get("proxy_url"),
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


def extract_handler(event: dict[str, Any], _context: Any) -> dict[str, Any]:
    """Triggered by ScrapeJobsQueue (SQS)."""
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
    """Triggered by DiscordNotifyQueue (BatchSize=10, BatchWindow=30s)."""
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

        for i in range(0, len(entries), 10):
            batch = entries[i : i + 10]
            embeds = [
                {
                    "title": f"{item['company']} - {item['title']}"[:250],
                    "url": item["url"],
                    "color": 5793266,
                    "fields": [
                        {"name": "Location", "value": item["location"][:250], "inline": True},
                        {
                            "name": "Matched",
                            "value": (", ".join(item["match_reasons"]) or "Title + Location")[:200],
                            "inline": True,
                        },
                    ],
                }
                for _, item in batch
            ]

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
