from __future__ import annotations

import json
import logging
import os
import random
from collections import defaultdict
from pathlib import Path
from typing import Any

import boto3
from curl_cffi import requests as cffi_requests

from data import DynamoJobStore
from extract import extract_job
from filters import find_keyword_hits, matches_location, matches_title
from normalize import fetch_board_listings

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

COMPANIES_PATH = Path(__file__).with_name("companies.json")


def _get_sqs() -> Any:
    return boto3.client("sqs")


def _get_store() -> DynamoJobStore:
    return DynamoJobStore()


def _load_companies() -> dict[str, dict[str, Any]]:
    """Flatten ATS-grouped companies.json into {lowercase_name: company_config}."""
    raw = json.loads(COMPANIES_PATH.read_text(encoding="utf-8"))
    registry: dict[str, dict[str, Any]] = {}
    for ats, entries in raw.items():
        for entry in entries:
            key = entry["name"].strip().lower()
            registry[key] = {**entry, "ats": ats}
    return registry


def discover_handler(event: dict[str, Any], _context: Any) -> dict[str, Any]:
    """
    Triggered by EventBridge Scheduler (reads active profiles from DynamoDB)
    or by a local/console test event supporting optional overrides:
    {"profiles": [...], "companies": ["RBC", "Bell"], "max_pages": 2, "seed_mode": true}
    """
    sqs = _get_sqs()
    store = _get_store()
    scrape_queue_url = os.environ["SCRAPE_QUEUE_URL"]
    max_delay = int(os.environ.get("SQS_MAX_DELAY_SECONDS", "90"))
    default_max_pages = int(os.environ.get("DEFAULT_MAX_PAGES", "2"))

    profiles = event.get("profiles") or store.load_active_profiles()
    registry = _load_companies()
    only_companies = {n.strip().lower() for n in (event.get("companies") or [])}

    # Group watching profiles by company so shared boards are fetched once
    company_groups: dict[str, dict[str, Any]] = {}
    for prof in profiles:
        requested = prof.get("companies") or ["*"]
        if "*" in requested:
            selected_keys = list(registry.keys())
        else:
            selected_keys = [
                name.strip().lower()
                for name in requested
                if name.strip().lower() in registry
            ]

        if only_companies:
            selected_keys = [k for k in selected_keys if k in only_companies]

        overrides = {
            k.strip().lower(): v
            for k, v in (prof.get("company_overrides") or {}).items()
        }

        for key in selected_keys:
            comp = dict(registry[key])
            ov = overrides.get(key, {})

            # Determine pages to fetch (event override > company config > env default)
            target_pages = int(
                event.get("max_pages")
                or ov.get("max_pages")
                or comp.get("max_pages")
                or default_max_pages
            )
            comp["max_pages"] = target_pages

            group = company_groups.setdefault(
                key,
                {"company": comp, "watchers": []},
            )
            group["company"]["max_pages"] = max(
                int(group["company"]["max_pages"]),
                target_pages,
            )

            seed_mode = (
                bool(event["seed_mode"])
                if "seed_mode" in event
                else bool(ov.get("seed_mode", prof.get("seed_mode", False)))
            )

            group["watchers"].append(
                {
                    "profile_id": prof["profile_id"],
                    "title_keywords": ov.get("title_keywords", prof.get("title_keywords", [])),
                    "seniority_flags": ov.get("seniority_flags", prof.get("seniority_flags", [])),
                    "location_keywords": ov.get("location_keywords", prof.get("location_keywords", [])),
                    "desc_keywords": ov.get("desc_keywords", prof.get("desc_keywords", [])),
                    "seed_mode": seed_mode,
                }
            )

    enqueued = 0
    errors: list[str] = []

    for group in company_groups.values():
        comp = group["company"]
        try:
            listings = fetch_board_listings(comp)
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

            store.mark_profile_notified([item["url_hash"] for _, item in batch], profile_id)

    return {"batchItemFailures": failures}