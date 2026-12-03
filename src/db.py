from __future__ import annotations

import hashlib
import os
from datetime import datetime, timezone
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

import boto3

TRACKING_PARAMS = {
    "utm_source",
    "utm_medium",
    "utm_campaign",
    "utm_term",
    "utm_content",
    "gh_src",
    "lever-source",
    "lever-origin",
    "source",
    "ref",
}


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def canonicalize_url(url: str) -> str:
    parsed = urlparse(url.strip())
    clean_query = [
        (k, v)
        for k, v in parse_qsl(parsed.query, keep_blank_values=False)
        if k.lower() not in TRACKING_PARAMS
    ]
    return urlunparse(
        (
            parsed.scheme.lower(),
            parsed.netloc.lower(),
            parsed.path.rstrip("/") or "/",
            "",
            urlencode(sorted(clean_query)),
            "",
        )
    )


def hash_url(canonical_url: str) -> str:
    return hashlib.sha256(canonical_url.encode("utf-8")).hexdigest()


def content_hash(title: str | None, desc: str | None) -> str:
    return hashlib.sha256(f"{title or ''}\n{desc or ''}".strip().encode("utf-8")).hexdigest()


class DynamoJobStore:
    def __init__(
        self,
        table_name: str | None = None,
        profiles_table_name: str | None = None,
    ) -> None:
        self.table_name = table_name or os.environ["JOBS_TABLE_NAME"]
        self.profiles_table_name = profiles_table_name or os.environ.get("PROFILES_TABLE_NAME")
        self.dynamodb = boto3.resource("dynamodb")
        self.table = self.dynamodb.Table(self.table_name)

    def load_active_profiles(self) -> list[dict[str, Any]]:
        """Read all enabled user profiles from ProfilesTable."""
        if not self.profiles_table_name:
            raise RuntimeError("PROFILES_TABLE_NAME is not configured")

        profiles_table = self.dynamodb.Table(self.profiles_table_name)
        items: list[dict[str, Any]] = []
        resp = profiles_table.scan()
        items.extend(resp.get("Items", []))

        while "LastEvaluatedKey" in resp:
            resp = profiles_table.scan(ExclusiveStartKey=resp["LastEvaluatedKey"])
            items.extend(resp.get("Items", []))

        return [p for p in items if p.get("active", True)]

    def get_profile_webhooks(self) -> dict[str, str]:
        return {
            p["profile_id"]: p["discord_webhook_url"]
            for p in self.load_active_profiles()
            if p.get("discord_webhook_url")
        }

    def filter_pending_urls(
        self,
        url_to_profiles: dict[str, list[str]],
        touch_existing: bool = True,
    ) -> dict[str, list[str]]:
        """
        Input: {job_url: [profile_ids whose Stage 1 filters matched]}.
        Updates last_seen_at on known URLs and returns only
        {job_url: [profile_ids not yet evaluated for this URL]}.
        """
        if not url_to_profiles:
            return {}

        hash_to_url: dict[str, str] = {}
        for u in url_to_profiles:
            hash_to_url[hash_url(canonicalize_url(u))] = u

        evaluated_map: dict[str, set[str]] = {}
        existing_hashes: set[str] = set()
        hashes = list(hash_to_url.keys())

        for i in range(0, len(hashes), 100):
            request_items = {
                self.table_name: {
                    "Keys": [{"url_hash": h} for h in hashes[i : i + 100]],
                    "ProjectionExpression": "url_hash, evaluated_profiles",
                }
            }
            while request_items:
                resp = self.dynamodb.batch_get_item(RequestItems=request_items)
                for item in resp.get("Responses", {}).get(self.table_name, []):
                    u_hash = item["url_hash"]
                    existing_hashes.add(u_hash)
                    evaluated_map[u_hash] = set(item.get("evaluated_profiles") or [])
                request_items = resp.get("UnprocessedKeys") or {}

        if touch_existing and existing_hashes:
            now = utc_now()
            for u_hash in existing_hashes:
                self.table.update_item(
                    Key={"url_hash": u_hash},
                    UpdateExpression="SET last_seen_at = :ts, is_active = :active",
                    ExpressionAttributeValues={":ts": now, ":active": True},
                )

        pending: dict[str, list[str]] = {}
        for u_hash, orig_url in hash_to_url.items():
            already_done = evaluated_map.get(u_hash, set())
            todo = [pid for pid in url_to_profiles[orig_url] if pid not in already_done]
            if todo:
                pending[orig_url] = todo

        return pending

    def record_job_evaluation(
        self,
        job: dict[str, Any],
        company: str,
        evaluated_profile_ids: list[str],
    ) -> str:
        """
        Persist lightweight metadata only (under 1 KB) and merge newly evaluated
        profile_ids into the evaluated_profiles set. Raw description is not stored.
        """
        now = utc_now()
        canon = canonicalize_url(job["url"])
        u_hash = hash_url(canon)
        desc = job.get("description") or ""

        update_expr = (
            "SET canonical_url = :url, company = :co, extract_method = :method, "
            "req_id = :req_id, title = :title, #loc = :loc, workplace_type = :wp, "
            "employment_type = :emp, posted_date = :posted, content_hash = :chash, "
            "last_seen_at = :now, is_active = :active, "
            "first_seen_at = if_not_exists(first_seen_at, :now)"
        )
        expr_values: dict[str, Any] = {
            ":url": canon,
            ":co": company,
            ":method": job.get("method"),
            ":req_id": job.get("req_id"),
            ":title": job.get("title"),
            ":loc": job.get("location"),
            ":wp": job.get("workplace_type"),
            ":emp": str(job.get("employment_type") or ""),
            ":posted": job.get("posted_date"),
            ":chash": content_hash(job.get("title"), desc),
            ":now": now,
            ":active": True,
        }

        cleaned_pids = {pid for pid in evaluated_profile_ids if pid}
        if cleaned_pids:
            update_expr += " ADD evaluated_profiles :pids"
            expr_values[":pids"] = cleaned_pids

        self.table.update_item(
            Key={"url_hash": u_hash},
            UpdateExpression=update_expr,
            ExpressionAttributeNames={"#loc": "location"},
            ExpressionAttributeValues=expr_values,
        )
        return u_hash

    def mark_profile_notified(self, url_hashes: list[str], profile_id: str) -> None:
        """Record which profile has been notified after Discord returns HTTP 200/204."""
        now = utc_now()
        for u_hash in url_hashes:
            self.table.update_item(
                Key={"url_hash": u_hash},
                UpdateExpression="SET last_notified_at = :ts ADD notified_profiles :pid",
                ExpressionAttributeValues={
                    ":ts": now,
                    ":pid": {profile_id},
                },
            )