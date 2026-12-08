import logging
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

import normalize

WORKDAY_URL = "https://rbc.wd3.myworkdayjobs.com/en-US/RBCGLOBAL1"
BOARD_URL = "https://jobs.example.com/search/?q=&locationsearch=Toronto"


class _FakeClient:
    """Stands in for StealthClient and records the JSON body of each Workday POST."""

    def __init__(self):
        self.posts = []

    def __enter__(self):
        return self

    def __exit__(self, *_):
        pass

    def request_with_backoff(self, method, url, **kwargs):
        if method == "POST":
            self.posts.append(kwargs["json"])
        return SimpleNamespace(
            status_code=200, json=lambda: {"total": 0, "jobPostings": []}
        )


def _fetch_workday(monkeypatch, **kwargs):
    client = _FakeClient()
    monkeypatch.setattr(normalize, "StealthClient", lambda proxy_url=None: client)
    monkeypatch.setattr(normalize, "jitter_sleep", lambda *_a, **_k: None)
    normalize.fetch_board_listings(WORKDAY_URL, max_pages=1, **kwargs)
    return client.posts


def test_workday_sends_facets_and_search_text_to_the_api(monkeypatch):
    posts = _fetch_workday(
        monkeypatch,
        facets={"locations": ["aea8255cf45601177996966c5aa70000"]},
        search_text=" engineer ",
    )

    assert posts == [
        {
            "appliedFacets": {"locations": ["aea8255cf45601177996966c5aa70000"]},
            "limit": 20,
            "offset": 0,
            "searchText": "engineer",
        }
    ]


def test_workday_defaults_to_no_facets_and_empty_search(monkeypatch):
    posts = _fetch_workday(monkeypatch)

    assert posts[0]["appliedFacets"] == {}
    assert posts[0]["searchText"] == ""


def _fetch_json(monkeypatch, url, payload, **kwargs):
    """fetch_board_listings for a JSON board: the fake client answers every request with payload."""

    class _JsonClient:
        def __enter__(self):
            return self

        def __exit__(self, *_):
            pass

        def request_with_backoff(self, method, request_url, **kwargs):
            return SimpleNamespace(status_code=200, json=lambda: payload)

    monkeypatch.setattr(normalize, "StealthClient", lambda proxy_url=None: _JsonClient())
    monkeypatch.setattr(normalize, "jitter_sleep", lambda *_a, **_k: None)
    return normalize.fetch_board_listings(url, max_pages=1, **kwargs)


# What a Workday search response lists as the board's own filters: groups, with nested ones
WORKDAY_FACETS = [
    {"facetParameter": "timeType", "descriptor": "Full/Part-time", "values": [{"descriptor": "Full time", "id": "ft"}]},
    {
        "facetParameter": "locationMainGroup",
        "values": [
            {
                "facetParameter": "locations",
                "values": [{"descriptor": "Toronto, Ontario, Canada", "id": "tor", "count": 3}],
            }
        ],
    },
]
ONE_POSTING = [{"externalPath": "/job/a", "title": "A"}]


def _workday_ignored(monkeypatch, facets, response_facets):
    """The facet keys fetch_board_listings reports as not being filters on the board."""
    payload = {"total": 1, "jobPostings": ONE_POSTING}
    if response_facets is not None:
        payload["facets"] = response_facets
    ignored = []
    _fetch_json(monkeypatch, WORKDAY_URL, payload, facets=facets, ignored_facets=ignored)
    return ignored


def test_workday_reports_a_facet_key_the_board_does_not_have(monkeypatch):
    # RBC-style: Workday ignores "Country" and returns every posting
    ignored = _workday_ignored(monkeypatch, {"Country": ["can"], "timeType": ["ft"]}, WORKDAY_FACETS)

    assert ignored == ["Country"]


def test_workday_facet_keys_that_exist_are_not_reported_even_when_nested(monkeypatch):
    ignored = _workday_ignored(monkeypatch, {"locations": ["tor"], "timeType": ["ft"]}, WORKDAY_FACETS)

    assert ignored == []


@pytest.mark.parametrize("response_facets", [None, [], "not a list"])
def test_workday_reports_nothing_when_the_response_lists_no_filters(monkeypatch, response_facets):
    # With no list to compare against there is no way to tell, so nothing is flagged
    assert _workday_ignored(monkeypatch, {"Country": ["can"]}, response_facets) == []


def test_ignored_facets_is_optional(monkeypatch):
    payload = {"total": 1, "jobPostings": ONE_POSTING, "facets": WORKDAY_FACETS}

    listings = _fetch_json(monkeypatch, WORKDAY_URL, payload, facets={"Country": ["can"]})

    assert len(listings) == 1


def _utc_days_ago(days):
    return datetime.now(timezone.utc) - timedelta(days=days)


def test_greenhouse_listing_age_comes_from_updated_at(monkeypatch):
    jobs = {
        "jobs": [
            {"absolute_url": "https://job-boards.greenhouse.io/acme/jobs/1", "title": "A",
             "updated_at": _utc_days_ago(2).isoformat()},
            {"absolute_url": "https://job-boards.greenhouse.io/acme/jobs/2", "title": "B"},
        ]
    }

    listings = _fetch_json(monkeypatch, "https://boards.greenhouse.io/acme", jobs)

    assert [item["posted_days_ago"] for item in listings] == [2, None]


def test_lever_listing_age_comes_from_created_at(monkeypatch):
    created_ms = int(_utc_days_ago(5).timestamp() * 1000)
    jobs = [
        {"hostedUrl": "https://jobs.lever.co/pcc/1", "text": "A", "createdAt": created_ms},
        {"hostedUrl": "https://jobs.lever.co/pcc/2", "text": "B"},
    ]

    listings = _fetch_json(monkeypatch, "https://jobs.lever.co/pcc", jobs)

    assert [item["posted_days_ago"] for item in listings] == [5, None]


def test_workday_listing_age_comes_from_posted_on_text(monkeypatch):
    postings = [
        {"externalPath": "/job/a", "title": "A", "postedOn": "Posted Today"},
        {"externalPath": "/job/b", "title": "B", "postedOn": "Posted 6 Days Ago"},
        {"externalPath": "/job/c", "title": "C", "postedOn": "Posted 30+ Days Ago"},
        {"externalPath": "/job/d", "title": "D"},
    ]

    listings = _fetch_json(monkeypatch, WORKDAY_URL, {"total": 4, "jobPostings": postings})

    assert [item["posted_days_ago"] for item in listings] == [0, 6, 30, None]


def _fetch_page(monkeypatch, body, url=BOARD_URL, status=200):
    """fetch_board_listings for a plain HTML or XML page that the fake client returns."""

    class _PageClient:
        def __enter__(self):
            return self

        def __exit__(self, *_):
            pass

        def request_with_backoff(self, method, request_url, **kwargs):
            return SimpleNamespace(status_code=status, text=body)

    monkeypatch.setattr(normalize, "StealthClient", lambda proxy_url=None: _PageClient())
    return normalize.fetch_board_listings(url)


# What a SuccessFactors search page links to: navigation, categories, pagination and postings
BOARD_HTML = """
<html><body>
  <a href="/">Home</a>
  <a href="/go/AML/2574017/">AML</a>
  <a href="/go/Data-Governance/8652647/">Data Governance</a>
  <a href="/search/?q=&startrow=25">Next page</a>
  <a href="/content/About-Us/?locale=en_US">About us</a>
  <a href="/job/Toronto-Data-Analyst-ON/1001/">Data Analyst</a>
  <a href="/job/Toronto-AML-Investigator-ON/1002/"> AML Investigator </a>
  <a href="/job/Toronto-Data-Analyst-ON/1001/">Data Analyst</a>
  <a href="https://jobs.example.com/job/Remote-QA-Engineer/1003/" aria-label="QA Engineer"></a>
  <a href="/job/Toronto-Icon-Only/1004/"></a>
</body></html>
"""


def test_html_board_keeps_only_links_that_look_like_job_postings(monkeypatch):
    listings = _fetch_page(monkeypatch, BOARD_HTML)

    # Category pages (/go/AML/...), pagination, nav and About us are not postings, even
    # though "AML" and "Data Governance" would match a title keyword
    assert [(j["url"], j["title"]) for j in listings] == [
        ("https://jobs.example.com/job/Toronto-Data-Analyst-ON/1001/", "Data Analyst"),
        ("https://jobs.example.com/job/Toronto-AML-Investigator-ON/1002/", "AML Investigator"),
        ("https://jobs.example.com/job/Remote-QA-Engineer/1003/", "QA Engineer"),
    ]


def test_html_board_listings_read_the_location_from_the_posting_link(monkeypatch):
    listings = _fetch_page(monkeypatch, BOARD_HTML)

    # The pages show no location, the links do; a slug with no region gives its first word
    assert [j["location"] for j in listings] == ["Toronto, ON", "Toronto, ON", "Remote"]


def test_html_board_listings_carry_no_age(monkeypatch):
    listings = _fetch_page(monkeypatch, BOARD_HTML)

    # A plain HTML list shows no date, so these postings are aged from the posting page itself
    assert listings and all(j.get("posted_days_ago") is None for j in listings)


@pytest.mark.parametrize(
    "path, is_job",
    [
        ("/job/Toronto-Analyst/123/", True),
        ("/ey/job/Toronto-Analyst/123-en_US", True),
        ("/careers/jobs/123/", True),
        ("/en/JobDetail/123", True),
        ("/go/AML/2574017/", False),
        ("/search/", False),
        ("/jobsatcity/search/", False),
        ("/content/Our-Jobs/", False),
        ("/", False),
    ],
)
def test_job_link_pattern(path, is_job):
    assert bool(normalize.JOB_LINK_RE.search(path)) is is_job


def test_html_board_without_job_links_warns_and_returns_nothing(monkeypatch, caplog):
    html = (
        '<a href="/">Home</a><a href="/go/AML/1/">AML</a>'
        '<a href="/search/">Search</a><a href="/careers">Careers</a>'
    )

    with caplog.at_level(logging.WARNING, logger="normalize"):
        listings = _fetch_page(monkeypatch, html)

    assert listings == []
    assert "No job-like links" in caplog.text
    assert BOARD_URL in caplog.text


def test_html_board_with_almost_no_links_is_still_an_empty_js_shell(monkeypatch):
    with pytest.raises(RuntimeError, match="empty JS shell"):
        _fetch_page(monkeypatch, '<a href="/">Home</a>')


def test_sitemap_listings_are_not_filtered_by_link_pattern(monkeypatch):
    # A sitemap lists postings only, so none of its URLs may be dropped
    sitemap = (
        '<?xml version="1.0"?><urlset>'
        "<url><loc>https://jobs.example.com/roles/data-analyst-1</loc></url>"
        "<url><loc>https://jobs.example.com/job/qa-2</loc></url>"
        "</urlset>"
    )

    listings = _fetch_page(monkeypatch, sitemap, url="https://jobs.example.com/sitemap.xml")

    assert [j["url"] for j in listings] == [
        "https://jobs.example.com/roles/data-analyst-1",
        "https://jobs.example.com/job/qa-2",
    ]


def test_html_board_error_status_still_raises(monkeypatch):
    with pytest.raises(RuntimeError, match="Board discovery failed"):
        _fetch_page(monkeypatch, "", status=503)
