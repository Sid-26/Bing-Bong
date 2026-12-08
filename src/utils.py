from datetime import date, datetime, timezone
from urllib.parse import parse_qsl, unquote, urlencode, urlparse, urlunparse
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


# A posting slug may end in a two-letter region, then a Canadian postal code: ...-ON or ...-ON-M5H-0B3
_JOB_SLUG_REGION_RE = re.compile(r"-([A-Z]{2})(?:-[A-Z]\d[A-Z]-\d[A-Z]\d)?$")


def location_from_job_url(url: str | None) -> str | None:
    """
    A location read from the slug of a SuccessFactors-style posting link, for pages that
    show no location text. The slug is <City>-<title words>[-<REGION>[-<postal code>]]:
    .../job/Toronto-Business-Analyst,-Payments-ON/604606817 gives "Toronto, ON", and a slug
    with no region gives just its first word ("Remote-Data-Analyst" gives "Remote"). This
    function does not decide which places are wanted: the profile's location_keywords do,
    so allowing or blocking a country or "remote" is a config change. None when the link
    has no /job/<slug> part.
    """
    if not url:
        return None
    parts = [unquote(p) for p in urlparse(url).path.split("/") if p]
    try:
        slug = parts[parts.index("job") + 1]
    except (ValueError, IndexError):
        return None
    city = slug.split("-", 1)[0].strip(", ")
    if not city:
        return None
    region = _JOB_SLUG_REGION_RE.search(slug)
    return f"{city}, {region.group(1)}" if region else city


def _utc_date(posted: object) -> date | None:
    """UTC calendar date of an ISO date/datetime string or epoch milliseconds; None otherwise."""
    if isinstance(posted, bool):
        return None
    if isinstance(posted, (int, float)):
        try:
            return datetime.fromtimestamp(posted / 1000, tz=timezone.utc).date()
        except (OverflowError, OSError, ValueError):
            return None
    if not isinstance(posted, str):
        return None
    try:
        parsed = datetime.fromisoformat(posted.strip())
    except ValueError:
        # Not strict ISO (e.g. "+0000" offsets, extra digits): fall back to its date part
        try:
            return date.fromisoformat(format_posted_date(posted) or "")
        except ValueError:
            return None
    # A date or datetime without an offset is taken as UTC already
    return (parsed.astimezone(timezone.utc) if parsed.tzinfo else parsed).date()


def posted_iso_date(posted: object) -> str | None:
    """YYYY-MM-DD (UTC) for an ISO string or epoch milliseconds; None when unreadable."""
    day = _utc_date(posted)
    return day.isoformat() if day else None


def days_since(posted: object, today: date | None = None) -> int | None:
    """
    Whole days from a posting date to today, both on the UTC calendar (a posting from
    today is 0). Takes an ISO date/datetime string or epoch milliseconds (Lever's
    createdAt). None when the date is missing or unreadable; a date in the future
    (clock skew between sites) counts as 0.
    """
    posted_day = _utc_date(posted)
    if posted_day is None:
        return None
    today = today or datetime.now(timezone.utc).date()
    return max(0, (today - posted_day).days)


def workday_posted_days(text: object) -> int | None:
    """
    Age in days from the text Workday shows in its job list: "Posted Today" is 0,
    "Posted Yesterday" 1, "Posted 3 Days Ago" 3 and "Posted 30+ Days Ago" 30 (at least
    that old). None when the text is missing or in another form.
    """
    if not isinstance(text, str):
        return None
    lowered = text.lower()
    if "today" in lowered:
        return 0
    if "yesterday" in lowered:
        return 1
    match = re.search(r"(\d+)\+?\s*days?\s*ago", lowered)
    return int(match.group(1)) if match else None


def within_age_window(age_days: int | None, max_age_days: object) -> bool:
    """
    True when a posting of this age passes the profile's max_age_days (an age equal to
    the limit still passes). No limit (missing, 0, negative or not a number) or an
    unknown age passes, so postings that carry no date are never dropped for age.
    """
    try:
        limit = int(max_age_days)
    except (TypeError, ValueError):
        return True
    if limit <= 0 or age_days is None:
        return True
    return age_days <= limit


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