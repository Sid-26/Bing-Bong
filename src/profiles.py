from __future__ import annotations

import json
import os
from typing import Any

import boto3

PROFILES_PREFIX = "profiles/"


def _get_json(s3: Any, bucket: str, key: str) -> Any:
    body = s3.get_object(Bucket=bucket, Key=key)["Body"].read()
    return json.loads(body)


def _flatten_companies(raw: dict[str, list[dict[str, Any]]]) -> list[dict[str, Any]]:
    """{ats: [entry, ...]} -> [{**entry, "ats": ats}, ...]"""
    return [{**entry, "ats": ats} for ats, entries in raw.items() for entry in entries]


def load_profile_config(profile_id: str) -> dict[str, Any]:
    """
    Read one profile's search settings from s3://$CONFIG_BUCKET/profiles/<profile_id>/.

    config.json holds title_keywords, seniority_flags, location_keywords and
    desc_keywords. companies.json holds the boards to scrape, grouped by ATS.
    Returns the config plus a flat "companies" list. Raises if either file is
    missing or invalid; the caller decides whether to skip the profile.
    """
    bucket = os.environ["CONFIG_BUCKET"]
    s3 = boto3.client("s3")
    prefix = f"{PROFILES_PREFIX}{profile_id}/"

    config = _get_json(s3, bucket, f"{prefix}config.json")
    raw_companies = _get_json(s3, bucket, f"{prefix}companies.json")
    return {**config, "companies": _flatten_companies(raw_companies)}
