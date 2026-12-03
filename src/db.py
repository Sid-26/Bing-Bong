from __future__ import annotations
import os
from typing import Any
import boto3
from utils import canonicalize_url, hash_url, utc_now, content_hash

dynamodb = boto3.resource("dynamodb")

class DynamoJobStore:
    def __init__(self, table_name: str | None = None) -> None:
        self.table_name = table_name or os.environ["JOBS_TABLE_NAME"]
        self.table = dynamodb.Table(self.table_name)

    def filter_new_urls(self, urls: list[str]) -> list[str]:
        """Batch-check DynamoDB (chunks of 100) and return only unseen URLs."""
        if not urls:
            return []

        hash_to_orig: dict[str, str] = {}
        for u in urls:
            canon = canonicalize_url(u)
            hash_to_orig[hash_url(canon)] = u

        existing: set[str] = set()
        hashes = list(hash_to_orig.keys())

        for i in range(0, len(hashes), 100):
            chunk = hashes[i : i + 100]
            resp = dynamodb.batch_get_item(
                RequestItems={
                    self.table_name: {
                        "Keys": [{"url_hash": h} for h in chunk],
                        "ProjectionExpression": "url_hash",
                    }
                }
            )
            for item in resp.get("Responses", {}).get(self.table_name, []):
                existing.add(item["url_hash"])

        return [orig for h, orig in hash_to_orig.items() if h not in existing]

    def save_job(
        self,
        job: dict[str, Any],
        company: str,
        matched: bool,
        match_reasons: list[str],
    ) -> str:
        """Persist extracted job and filter outcome. Returns url_hash."""
        now = utc_now()
        canon = canonicalize_url(job["url"])
        u_hash = hash_url(canon)
        desc = job.get("description") or ""

        self.table.put_item(
            Item={
                "url_hash": u_hash,
                "canonical_url": canon,
                "company": company,
                "extract_method": job.get("method"),
                "req_id": job.get("req_id"),
                "title": job.get("title"),
                "location": job.get("location"),
                "workplace_type": job.get("workplace_type"),
                "employment_type": str(job.get("employment_type") or ""),
                "posted_date": job.get("posted_date"),
                # "description_text": desc[:300_000],  # Guard 400 KB item limit
                "content_hash": content_hash(job.get("title"), desc),
                "matched": matched,
                "match_reasons": match_reasons,
                "first_seen_at": now,
                "last_seen_at": now,
                "is_active": True,
            }
        )
        return u_hash

    def mark_notified(self, url_hashes: list[str]) -> None:
        now = utc_now()
        for u_hash in url_hashes:
            self.table.update_item(
                Key={"url_hash": u_hash},
                UpdateExpression="SET notified_at = :ts",
                ExpressionAttributeValues={":ts": now},
            )