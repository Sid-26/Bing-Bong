from datetime import datetime, timezone
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse
import hashlib
import re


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


def format_posted_date(raw: object) -> str | None:
    """YYYY-MM-DD from an ISO date or datetime string; None when absent or in another format."""
    match = re.match(r"\s*(\d{4}-\d{2}-\d{2})", raw) if isinstance(raw, str) else None
    return match.group(1) if match else None


def canonicalize_url(url: str) -> str:
    parsed = urlparse(url.strip())
    clean_query = [
        (k, v)
        for k, v in parse_qsl(parsed.query, keep_blank_values=False)
        if k.lower() not in TRACKING_PARAMS
    ]
    return urlunparse((
        parsed.scheme.lower(),
        parsed.netloc.lower(),
        parsed.path.rstrip("/") or "/",
        "",
        urlencode(sorted(clean_query)),
        "",
    ))


def hash_url(canonical_url: str) -> str:
    return hashlib.sha256(canonical_url.encode("utf-8")).hexdigest()


def content_hash(title: str | None, desc: str | None) -> str:
    return hashlib.sha256(f"{title or ''}\n{desc or ''}".strip().encode("utf-8")).hexdigest()