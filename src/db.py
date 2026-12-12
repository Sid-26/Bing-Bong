from __future__ import annotations

import os
import random
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any
from utils import utc_now, canonicalize_url, hash_url, content_hash

import boto3
from boto3.dynamodb.conditions import Attr
from botocore.exceptions import ClientError

# is_active is the "processed" flag on a job row:
#   True  = waiting for the cron job
#   False = processed (by the cron, whether it succeeded or failed) or extraction failed
# It never goes back to True. The cleanup job deletes False rows once they are old enough.

# LLM scores live in their own fields and never touch is_active:
#   scores.<profile_id>      the saved result of one scoring run for that profile
#   score_notified_profiles  profiles whose scored alert Discord has accepted
# The scorer's daily counters are rows keyed "#score-quota#<profile>#<UTC date>". They are
# written inactive with a first_seen_at, so the cleanup job deletes them like any old row.
SCORE_QUOTA_PREFIX = "#score-quota#"

# BatchGetItem hands back UnprocessedKeys when the table is throttled. Retry with
# exponential backoff and give up after this many calls instead of hammering the table.
BATCH_GET_MAX_ATTEMPTS = 5
BATCH_GET_BACKOFF_BASE_SECONDS = 0.2
BATCH_GET_BACKOFF_CAP_SECONDS = 2.0


class DynamoJobStore:
    def __init__(self, table_name: str | None = None) -> None:
        self.table_name = table_name or os.environ["JOBS_TABLE_NAME"]
        self.dynamodb = boto3.resource("dynamodb")
        self.table = self.dynamodb.Table(self.table_name)

    def _batch_get_jobs(self, url_hashes: list[str], projection: str) -> list[dict[str, Any]]:
        """
        BatchGetItem on the jobs table in chunks of 100. Unprocessed keys are retried
        with exponential backoff and jitter; after BATCH_GET_MAX_ATTEMPTS calls this
        raises, because silently dropping keys would make known postings look new
        (re-extracted) or already-sent alerts look unsent (duplicate Discord posts).
        """
        items: list[dict[str, Any]] = []
        for i in range(0, len(url_hashes), 100):
            request_items = {
                self.table_name: {
                    "Keys": [{"url_hash": h} for h in url_hashes[i : i + 100]],
                    "ProjectionExpression": projection,
                }
            }
            attempt = 0
            while request_items:
                resp = self.dynamodb.batch_get_item(RequestItems=request_items)
                items.extend(resp.get("Responses", {}).get(self.table_name, []))
                request_items = resp.get("UnprocessedKeys") or {}
                if not request_items:
                    break

                attempt += 1
                if attempt >= BATCH_GET_MAX_ATTEMPTS:
                    unprocessed = len(request_items[self.table_name]["Keys"])
                    raise RuntimeError(
                        f"DynamoDB still throttling after {attempt} attempts: "
                        f"{unprocessed} keys unprocessed"
                    )
                delay = min(
                    BATCH_GET_BACKOFF_CAP_SECONDS,
                    BATCH_GET_BACKOFF_BASE_SECONDS * 2**attempt,
                )
                time.sleep(delay * random.uniform(0.5, 1.0))
        return items

    def filter_pending_urls(
        self,
        url_to_profiles: dict[str, list[str]],
        touch_existing: bool = True,
    ) -> dict[str, list[str]]:
        """
        Input: {job_url: [profile_ids whose Stage 1 filters matched]}.
        Optionally refreshes last_seen_at on known URLs and returns only
        {job_url: [profile_ids not yet evaluated for this URL]}.
        Rows marked inactive (is_active = False) are skipped entirely.
        """
        if not url_to_profiles:
            return {}

        hash_to_url: dict[str, str] = {}
        for u in url_to_profiles:
            hash_to_url[hash_url(canonicalize_url(u))] = u

        evaluated_map: dict[str, set[str]] = {}
        existing_hashes: set[str] = set()
        inactive_hashes: set[str] = set()

        for item in self._batch_get_jobs(
            list(hash_to_url.keys()), "url_hash, evaluated_profiles, is_active"
        ):
            u_hash = item["url_hash"]
            existing_hashes.add(u_hash)
            evaluated_map[u_hash] = set(item.get("evaluated_profiles") or [])
            if item.get("is_active") is False:
                inactive_hashes.add(u_hash)

        if touch_existing and existing_hashes:
            now = utc_now()
            for u_hash in existing_hashes:
                # Only last_seen_at: is_active is never set back to True here
                self.table.update_item(
                    Key={"url_hash": u_hash},
                    UpdateExpression="SET last_seen_at = :ts",
                    ExpressionAttributeValues={":ts": now},
                )

        pending: dict[str, list[str]] = {}
        for u_hash, orig_url in hash_to_url.items():
            if u_hash in inactive_hashes:
                continue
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
        matched_profile_ids: list[str] | None = None,
    ) -> str:
        """
        Persist lightweight metadata only (under 1 KB) and merge profile_ids into two
        sets: evaluated_profiles (ran through extraction, Discover never repeats it)
        and matched_profiles (passed every one of the profile's filters, whether or not
        an alert was sent). Raw description is not stored. is_active is set to True
        only when the row is created; a row that is already marked inactive stays
        inactive.
        """
        now = utc_now()
        canon = canonicalize_url(job["url"])
        u_hash = hash_url(canon)
        desc = job.get("description") or ""

        update_expr = (
            "SET canonical_url = :url, company = :co, extract_method = :method, "
            "req_id = :req_id, title = :title, #loc = :loc, workplace_type = :wp, "
            "employment_type = :emp, posted_date = :posted, content_hash = :chash, "
            "last_seen_at = :now, is_active = if_not_exists(is_active, :active), "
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

        # DynamoDB sets cannot be empty, so only add the ones that have members
        add_clauses: list[str] = []
        cleaned_pids = {pid for pid in evaluated_profile_ids if pid}
        if cleaned_pids:
            add_clauses.append("evaluated_profiles :pids")
            expr_values[":pids"] = cleaned_pids
        matched_pids = {pid for pid in (matched_profile_ids or []) if pid}
        if matched_pids:
            add_clauses.append("matched_profiles :matched")
            expr_values[":matched"] = matched_pids
        if add_clauses:
            update_expr += " ADD " + ", ".join(add_clauses)

        self.table.update_item(
            Key={"url_hash": u_hash},
            UpdateExpression=update_expr,
            ExpressionAttributeNames={"#loc": "location"},
            ExpressionAttributeValues=expr_values,
        )
        return u_hash

    def record_extract_failure(self, url: str) -> None:
        """
        Mark a posting whose extraction failed on its last attempt as processed
        (is_active = False), so Discover never retries it and the cron skips it.
        first_seen_at is stamped so the cleanup job's age rule applies to it. A new
        row holds only url_hash, canonical_url, is_active and first_seen_at (no
        company, so it stays out of the company index).
        """
        canon = canonicalize_url(url)
        self.table.update_item(
            Key={"url_hash": hash_url(canon)},
            UpdateExpression=(
                "SET is_active = :inactive, "
                "canonical_url = if_not_exists(canonical_url, :url), "
                "first_seen_at = if_not_exists(first_seen_at, :now)"
            ),
            ExpressionAttributeValues={":inactive": False, ":url": canon, ":now": utc_now()},
        )

    def get_notified_profiles(self, url_hashes: set[str] | list[str]) -> dict[str, set[str]]:
        """{url_hash: {profile_ids already notified}} for the given postings."""
        notified: dict[str, set[str]] = {}
        for item in self._batch_get_jobs(list(set(url_hashes)), "url_hash, notified_profiles"):
            notified[item["url_hash"]] = set(item.get("notified_profiles") or [])
        return notified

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

    def delete_inactive_older_than(self, days: int, max_deletes: int | None = None) -> int:
        """
        Delete rows marked inactive (is_active = False) whose first_seen_at is more
        than `days` days ago. Each delete re-checks is_active = False. Stops after
        max_deletes rows so one run stays within the table's write capacity; the next
        run picks up the rest. Returns the number deleted.
        """
        cutoff = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
        scan_kwargs: dict[str, Any] = {
            "FilterExpression": Attr("is_active").eq(False) & Attr("first_seen_at").lt(cutoff),
            "ProjectionExpression": "url_hash",
        }
        deleted = 0

        while True:
            resp = self.table.scan(**scan_kwargs)
            for item in resp.get("Items", []):
                if max_deletes is not None and deleted >= max_deletes:
                    return deleted
                try:
                    self.table.delete_item(
                        Key={"url_hash": item["url_hash"]},
                        ConditionExpression=Attr("is_active").eq(False),
                    )
                    deleted += 1
                except ClientError as exc:
                    if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
                        raise

            if "LastEvaluatedKey" not in resp:
                return deleted
            scan_kwargs["ExclusiveStartKey"] = resp["LastEvaluatedKey"]

    def get_score_state(self, url_hash: str, profile_id: str) -> tuple[dict[str, Any] | None, bool]:
        """(this profile's saved score or None, whether its scored alert was already sent)."""
        item = self.table.get_item(
            Key={"url_hash": url_hash},
            ProjectionExpression="scores, score_notified_profiles",
        ).get("Item") or {}
        score = (item.get("scores") or {}).get(profile_id)
        notified = profile_id in set(item.get("score_notified_profiles") or [])
        return (_plain(score) if score is not None else None), notified

    def save_score(self, url_hash: str, profile_id: str, score: dict[str, Any]) -> None:
        """
        Store one profile's score under scores.<profile_id>, creating the map when the row
        has none. Raises ConditionalCheckFailedException when the row itself is gone, so a
        score never creates a row of its own.
        """
        try:
            self.table.update_item(
                Key={"url_hash": url_hash},
                UpdateExpression="SET scores.#p = :s",
                ConditionExpression="attribute_exists(scores)",
                ExpressionAttributeNames={"#p": profile_id},
                ExpressionAttributeValues={":s": score},
            )
        except ClientError as exc:
            if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
                raise
            self.table.update_item(
                Key={"url_hash": url_hash},
                UpdateExpression="SET scores = :m",
                ConditionExpression="attribute_exists(url_hash) AND attribute_not_exists(scores)",
                ExpressionAttributeValues={":m": {profile_id: score}},
            )

    def mark_score_notified(self, url_hash: str, profile_id: str) -> None:
        """Record that Discord accepted this profile's scored alert for the posting."""
        self.table.update_item(
            Key={"url_hash": url_hash},
            UpdateExpression="SET last_score_notified_at = :ts ADD score_notified_profiles :pid",
            ExpressionAttributeValues={":ts": utc_now(), ":pid": {profile_id}},
        )

    @staticmethod
    def _quota_key(profile_id: str, day: str) -> dict[str, str]:
        return {"url_hash": f"{SCORE_QUOTA_PREFIX}{profile_id}#{day}"}

    def score_quota_used(self, profile_id: str, day: str) -> int:
        """LLM calls already made for this profile on this UTC date (YYYY-MM-DD)."""
        item = self.table.get_item(
            Key=self._quota_key(profile_id, day), ProjectionExpression="used"
        ).get("Item") or {}
        return int(item.get("used") or 0)

    def use_score_quota(self, profile_id: str, day: str) -> None:
        """Count one LLM call against this profile's daily cap."""
        self.table.update_item(
            Key=self._quota_key(profile_id, day),
            UpdateExpression=(
                "SET is_active = :inactive, first_seen_at = if_not_exists(first_seen_at, :now) "
                "ADD used :one"
            ),
            ExpressionAttributeValues={":inactive": False, ":now": utc_now(), ":one": 1},
        )


def _plain(value: Any) -> Any:
    """DynamoDB hands numbers back as Decimal: turn them into int (or float) again."""
    if isinstance(value, dict):
        return {k: _plain(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_plain(v) for v in value]
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    return value
