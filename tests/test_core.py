from datetime import datetime, timezone
from types import SimpleNamespace

from extract import extract_backend_api, parse_json_ld
from filters import find_keyword_hits, matches_location, matches_title
from utils import canonicalize_url, hash_url


TITLE_KWS = ["ml", "software", "developer", "analyst", "service desk"]
BLACKLIST = ["senior", "sr", "lead", "ii", "iv", "vi", "co-op", "intern"]
LOCATIONS = ["ontario", "toronto", "remote"]


def test_title_word_boundaries_prevent_false_rejections():
    # "vi" must not reject "Service Desk"; "iv" must not reject "Creative"
    assert matches_title("IT Service Desk Analyst", TITLE_KWS, BLACKLIST)
    assert matches_title("Creative Software Developer", TITLE_KWS, BLACKLIST)
    # "ml" must not match inside "HTML"
    assert not matches_title("HTML Designer", ["ml"], BLACKLIST)


def test_blacklist_blocks_senior_and_roman_numerals():
    assert not matches_title("Senior Software Developer", TITLE_KWS, BLACKLIST)
    assert not matches_title("Sr. Data Analyst", TITLE_KWS, BLACKLIST)
    assert not matches_title("Software Developer II", TITLE_KWS, BLACKLIST)
    assert not matches_title("Software Developer (Co-op)", TITLE_KWS, BLACKLIST)


def test_location_two_stage_rules():
    # Stage 1 (allow_missing=True): ambiguous Workday strings pass through
    assert matches_location("2 Locations", None, LOCATIONS, allow_missing=True)
    # Stage 2 (allow_missing=False): ambiguous or missing locations are rejected
    assert not matches_location("2 Locations", None, LOCATIONS, allow_missing=False)
    assert not matches_location(None, None, LOCATIONS, allow_missing=False)

    # Province code ON and Schema.org TELECOMMUTE match
    assert matches_location("Waterloo, ON, Canada", None, LOCATIONS)
    assert matches_location("United States", "TELECOMMUTE", LOCATIONS)
    assert not matches_location("New York, NY", None, LOCATIONS)


def test_canonicalize_url_strips_tracking_params():
    u1 = "https://Boards.Greenhouse.io/acme/jobs/123/?utm_source=linkedin&gh_src=abc"
    u2 = "https://boards.greenhouse.io/acme/jobs/123"
    assert canonicalize_url(u1) == u2
    assert hash_url(canonicalize_url(u1)) == hash_url(canonicalize_url(u2))


class _JsonApiClient:
    """Answers every request with one JSON payload, like a board's public job API."""

    def __init__(self, payload):
        self.payload = payload

    def request_with_backoff(self, method, url, **kwargs):
        return SimpleNamespace(status_code=200, json=lambda: self.payload)


def test_lever_posted_date_is_the_created_at_day():
    created_ms = int(datetime(2026, 11, 30, 23, 30, tzinfo=timezone.utc).timestamp() * 1000)
    payload = {"id": "abc", "text": "Data Analyst", "categories": {}, "createdAt": created_ms}

    job = extract_backend_api("https://jobs.lever.co/pcc/abc", _JsonApiClient(payload))

    assert job["posted_date"] == "2026-11-30"


def test_lever_posting_without_created_at_has_no_posted_date():
    payload = {"id": "abc", "text": "Data Analyst", "categories": {}}

    job = extract_backend_api("https://jobs.lever.co/pcc/abc", _JsonApiClient(payload))

    assert job["posted_date"] is None


def test_greenhouse_posted_date_is_updated_at():
    payload = {"id": 101, "title": "Data Analyst", "updated_at": "2026-12-03T14:22:11-05:00"}

    job = extract_backend_api(
        "https://boards.greenhouse.io/acme/jobs/101", _JsonApiClient(payload)
    )

    assert job["posted_date"] == "2026-12-03T14:22:11-05:00"


def test_parse_json_ld_merges_multiple_locations():
    html_doc = """
    <html><head>
      <script type="application/ld+json">
      {
        "@context": "https://schema.org",
        "@type": "JobPosting",
        "title": "Junior Software Developer",
        "identifier": {"value": "REQ-42"},
        "jobLocationType": "TELECOMMUTE",
        "jobLocation": [
          {"@type": "Place", "address": {"addressLocality": "New York", "addressRegion": "NY"}},
          {"@type": "Place", "address": {"addressLocality": "Toronto", "addressRegion": "ON"}}
        ],
        "description": "&lt;p&gt;Build APIs with Python and AWS.&lt;/p&gt;"
      }
      </script>
    </head></html>
    """
    job = parse_json_ld(html_doc, "https://example.com/jobs/42", method="stealth_jsonld")
    assert job is not None
    assert job["title"] == "Junior Software Developer"
    assert job["req_id"] == "REQ-42"
    assert "Toronto, ON" in job["location"]
    assert "Python and AWS" in job["description"]
    assert find_keyword_hits(job["description"], ["python", "java"]) == ["python"]