from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

import extract as extract_module
from extract import extract_backend_api, parse_json_ld
from filters import find_keyword_hits, matches_location, matches_title
from utils import canonicalize_url, hash_url, location_from_job_url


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


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        # Real SuccessFactors posting links: <City>-<title words>-<region>[-<postal code>]
        ("https://jobs.scotiabank.com/job/Toronto-Business-System-Analyst%2C-Payments-ON/604606817", "Toronto, ON"),
        ("https://careers.ey.com/ey/job/Toronto-Analyst-or-Associate%2C-Debt-Capital-Advisory-ON-M5H-0B3/", "Toronto, ON"),
        ("https://jobs.opg.com/job/Pickering-Project-Leader-ON-L1V-2R5/608611417/", "Pickering, ON"),
        (
            "https://careers.deloitte.ca/job/Toronto%2C-ON-conseiller-principal-ou-conseill%C3%A8re-principale"
            "-MS-Dynamics-365-F&O%2C-Cha%C3%AEne-de-l'approvisionnement-ON-M5H-0A9/1278802700/",
            "Toronto, ON",
        ),
        ("https://x.example.com/job/Remote-Data-Analyst-ON/12", "Remote, ON"),
        # The parser reads what the link says and does not judge it: any region, or none
        ("https://x.example.com/job/Austin-Data-Engineer-TX/12", "Austin, TX"),
        ("https://x.example.com/job/Remote-Data-Analyst/12", "Remote"),
        ("https://x.example.com/job/Toronto-Business-Analyst/12", "Toronto"),
        # Not a posting link
        ("https://x.example.com/careers/abc-ON", None),
        ("https://x.example.com/job/", None),
        ("", None),
        (None, None),
    ],
)
def test_location_from_job_url(url, expected):
    assert location_from_job_url(url) == expected


@pytest.mark.parametrize(
    ("url", "passes"),
    [
        ("https://x.example.com/job/Toronto-Business-Analyst-ON/1", True),
        ("https://x.example.com/job/Mississauga-Business-Analyst-ON/1", True),  # "ON" via the Ontario rule
        ("https://x.example.com/job/Remote-Data-Analyst/1", True),
        ("https://x.example.com/job/Remote-Data-Analyst-TX/1", True),  # "remote" is in the keywords
        ("https://x.example.com/job/Austin-Data-Engineer-TX/1", False),
        ("https://x.example.com/job/Chicago-Data-Engineer-IL-60601/1", False),
    ],
)
def test_the_location_keywords_decide_whether_a_link_location_is_wanted(url, passes):
    # LOCATIONS is Canada and remote only: nothing about countries lives in the parser
    assert matches_location(location_from_job_url(url), None, LOCATIONS, allow_missing=False) is passes


class _NullClient:
    def __init__(self, **_kwargs):
        pass

    def __enter__(self):
        return self

    def __exit__(self, *_):
        pass


def _extract_direct(monkeypatch, url, page_result):
    """extract_job when the board has no backend API and the page itself returns page_result."""
    monkeypatch.setattr(extract_module, "StealthClient", _NullClient)
    monkeypatch.setattr(extract_module, "extract_backend_api", lambda *_a, **_k: None)
    monkeypatch.setattr(extract_module, "extract_direct_stealth", lambda *_a, **_k: page_result)
    return extract_module.extract_job(url)


def test_extract_falls_back_to_the_location_in_the_link_when_the_page_has_none(monkeypatch):
    url = "https://jobs.scotiabank.com/job/Toronto-Business-System-Analyst%2C-Payments-ON/604606817"

    job = _extract_direct(monkeypatch, url, {"method": "stealth_html", "title": "T", "location": None})

    assert job["location"] == "Toronto, ON"


def test_extract_keeps_the_location_the_page_gives(monkeypatch):
    url = "https://jobs.scotiabank.com/job/Toronto-Business-System-Analyst%2C-Payments-ON/604606817"

    job = _extract_direct(monkeypatch, url, {"method": "stealth_jsonld", "title": "T", "location": "Ottawa, ON"})

    assert job["location"] == "Ottawa, ON"


def test_extract_leaves_the_location_empty_when_the_link_is_not_a_posting_link(monkeypatch):
    job = _extract_direct(
        monkeypatch,
        "https://x.example.com/careers/software-engineer",
        {"method": "stealth_html", "location": None},
    )

    assert job["location"] is None


def _posting_page(meta=""):
    """A server-rendered posting page with no JSON-LD, as SuccessFactors sends."""
    return f"<html><head>{meta}</head><body><h1>Data Analyst</h1><main>Build dashboards.</main></body></html>"


@pytest.mark.parametrize(
    "content, expected",
    [
        ("Mon Dec 28 02:00:00 UTC 2026", "2026-12-28"),
        ("Thu Dec 03 00:00:00 UTC 2026", "2026-12-03"),
        ("2026-12-28", "2026-12-28"),
        ("next week", None),
        ("", None),
    ],
)
def test_posting_page_date_is_read_from_the_date_posted_tag(content, expected):
    page = _posting_page(f'<meta itemprop="datePosted" content="{content}">')

    job = extract_module.parse_visible_text(page, "https://jobs.example.com/job/Toronto-Data-Analyst-ON/1/")

    assert job["posted_date"] == expected


def test_posting_page_without_a_date_tag_has_no_posted_date():
    job = extract_module.parse_visible_text(_posting_page(), "https://jobs.example.com/job/Toronto-Data-Analyst-ON/1/")

    assert job["posted_date"] is None
    assert job["title"] == "Data Analyst"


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