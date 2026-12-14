from __future__ import annotations

import json
import logging
import os
from typing import Any

import boto3

logger = logging.getLogger(__name__)

# Each profile is a folder in the config bucket:
#   profiles/<profile_id>/config.json  search settings (title_keywords, blacklist,
#                                      location_keywords, desc_keywords) plus
#                                      discord_webhook_url, profile_name (label shown on
#                                      alerts), active (default true), seed_mode (default
#                                      false), max_age_days and boards_file
# max_age_days: only postings up to this many days old (UTC days, a posting of exactly
# that age still counts) are alerted. Missing or 0 means no limit. Postings that show no
# posting date are never dropped for age.
# boards_file is a full S3 key from the bucket root (any folder), e.g.
# "profiles/sid/boards.json" or "shared/tech.json". It holds the boards to scrape, grouped
# by ATS. When a profile sets none, DEFAULT_BOARDS_FILE at the bucket root is used.
#
# scoring (optional) turns on the LLM scorer for the profile. Postings that pass all of the
# profile's filters are scored against its resumes and the ones at or above the threshold
# go to a second webhook; the regular alerts are unchanged. Keys: enabled, model,
# webhook_url, threshold (0-100), max_per_day (LLM calls per UTC day), max_preference_boost
# (how far the preferences may lift a total above the resume fit), weights (skills,
# experience, role, education, location, work_mode, yoe) and preferences: locations (a ranked
# list of {"match": [words], "score": n}), other_location_score, work_mode (remote,
# hybrid_max, hybrid_day_penalty, hybrid_unknown_days, onsite, unknown), yoe (scores: years
# -> score, more_score, unknown_years, cap: {min_years, max_total}) and notes (text the
# model reads when judging role fit). Resumes are the .md and .txt files in
# profiles/<profile_id>/resumes/; a resume's id is its file name without the extension.
PROFILES_PREFIX = "profiles/"
DEFAULT_BOARDS_FILE = "boards.json"
RESUMES_FOLDER = "resumes/"
RESUME_EXTENSIONS = (".md", ".txt")


def _get_json(s3: Any, bucket: str, key: str) -> Any:
    body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    return json.loads(body)


def _flatten_companies(raw: dict[str, list[dict[str, Any]]]) -> list[dict[str, Any]]:
    """{ats: [entry, ...]} -> [{**entry, "ats": ats}, ...]"""
    return [{**entry, "ats": ats} for ats, entries in raw.items() for entry in entries]


def list_profile_ids() -> list[str]:
    """Profile ids are the folders directly under profiles/ in the config bucket."""
    bucket = os.environ["CONFIG_BUCKET"]
    paginator = boto3.client("s3").get_paginator("list_objects_v2")
    ids: list[str] = []
    for page in paginator.paginate(Bucket=bucket, Prefix=PROFILES_PREFIX, Delimiter="/"):
        for folder in page.get("CommonPrefixes", []):
            ids.append(folder["Prefix"][len(PROFILES_PREFIX) :].rstrip("/"))
    return ids


def load_profile_config(profile_id: str) -> dict[str, Any]:
    """
    Read one profile's settings from s3://$CONFIG_BUCKET/profiles/<profile_id>/.

    config.json holds title_keywords, blacklist, location_keywords, desc_keywords,
    discord_webhook_url, profile_name, active, seed_mode and boards_file. The boards
    file is the S3 key named by boards_file (from the bucket root, so it may live in
    any folder; default boards.json at the root) and holds the boards to scrape,
    grouped by ATS. Returns the config plus the folder name as "profile_id" and a
    flat "companies" list. Raises if either file is missing or invalid; the caller
    decides whether to skip the profile.
    """
    bucket = os.environ["CONFIG_BUCKET"]
    s3 = boto3.client("s3")

    config = _get_json(s3, bucket, f"{PROFILES_PREFIX}{profile_id}/config.json")
    boards_key = (config.get("boards_file") or DEFAULT_BOARDS_FILE).lstrip("/")
    raw_companies = _get_json(s3, bucket, boards_key)
    return {
        **config,
        "profile_id": profile_id,
        "companies": _flatten_companies(raw_companies),
    }


def load_active_profiles() -> list[dict[str, Any]]:
    """
    Every profile folder whose config.json does not set "active": false. A profile
    with missing or invalid files is skipped and logged so one bad profile cannot
    stop the others.
    """
    profiles: list[dict[str, Any]] = []
    for profile_id in list_profile_ids():
        try:
            profile = load_profile_config(profile_id)
        except Exception as exc:
            logger.exception("Skipping profile %s: bad or missing S3 config: %s", profile_id, exc)
            continue
        if profile.get("active", True):
            profiles.append(profile)
    return profiles


def load_notify_settings(profile_id: str) -> tuple[str | None, str]:
    """
    What Notify needs for one profile, from a single read of its config.json:
    (discord webhook url, display name). The webhook is None when the profile is
    inactive or has none set. The display name is "profile_name" from config.json,
    falling back to the folder name. Raises if config.json is missing or unreadable.
    """
    bucket = os.environ["CONFIG_BUCKET"]
    config = _get_json(boto3.client("s3"), bucket, f"{PROFILES_PREFIX}{profile_id}/config.json")
    profile_name = config.get("profile_name") or profile_id
    if not config.get("active", True):
        return None, profile_name
    return config.get("discord_webhook_url") or None, profile_name


def load_scoring_settings(profile_id: str) -> dict[str, Any]:
    """
    What the scorer needs for one profile: the "scoring" block of its config.json plus
    "profile_name", "active" and "resumes" ({resume id: text}, read from the .md and .txt
    files directly under profiles/<profile_id>/resumes/). Raises if config.json is missing
    or unreadable.
    """
    bucket = os.environ["CONFIG_BUCKET"]
    s3 = boto3.client("s3")
    config = _get_json(s3, bucket, f"{PROFILES_PREFIX}{profile_id}/config.json")

    prefix = f"{PROFILES_PREFIX}{profile_id}/{RESUMES_FOLDER}"
    resumes: dict[str, str] = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            name = obj["Key"][len(prefix) :]
            if "/" in name or not name.lower().endswith(RESUME_EXTENSIONS):
                continue
            body = s3.get_object(Bucket=bucket, Key=obj["Key"])["Body"].read()
            text = body.decode("utf-8", errors="replace").strip()
            if text:
                resumes[name.rsplit(".", 1)[0]] = text

    return {
        **(config.get("scoring") or {}),
        "profile_name": config.get("profile_name") or profile_id,
        "active": config.get("active", True),
        "resumes": resumes,
    }
