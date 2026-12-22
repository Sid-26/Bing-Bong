import logging
import re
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


# --- Search pages: SuccessFactors shows 25 results a page and takes the offset as startrow

SEARCH_URL = "https://jobs.example.com/search/?q=&locationsearch=Toronto&sortColumn=referencedate"


def _results_page(first_id, count):
    links = "".join(f'<a href="/job/Toronto-Analyst-ON/{n}/">Analyst {n}</a>' for n in range(first_id, first_id + count))
    return f'<html><body><a href="/">Home</a><a href="/content/a">A</a><a href="/content/b">B</a>{links}</body></html>'


def _fetch_pages(monkeypatch, pages, url=SEARCH_URL, max_pages=3):
    """fetch_board_listings where pages maps a startrow to (status, html); returns (listings, urls asked)."""
    asked = []

    class _SearchClient:
        def __enter__(self):
            return self

        def __exit__(self, *_):
            pass

        def request_with_backoff(self, method, request_url, **kwargs):
            asked.append(request_url)
            offset = re.search(r"startrow=(\d+)", request_url)
            status, body = pages.get(int(offset.group(1)) if offset else 0, (200, _results_page(0, 0)))
            return SimpleNamespace(status_code=status, text=body)

    monkeypatch.setattr(normalize, "StealthClient", lambda proxy_url=None: _SearchClient())
    return normalize.fetch_board_listings(url, max_pages=max_pages), asked


def _ids(listings):
    return [int(job["url"].rstrip("/").rsplit("/", 1)[-1]) for job in listings]


def test_search_board_reads_later_pages_up_to_max_pages(monkeypatch):
    pages = {0: (200, _results_page(100, 25)), 25: (200, _results_page(200, 25)),
             50: (200, _results_page(300, 25)), 75: (200, _results_page(400, 25))}

    listings, asked = _fetch_pages(monkeypatch, pages)

    assert _ids(listings) == [*range(100, 125), *range(200, 225), *range(300, 325)]
    # The configured parameters (sort, location) travel to every page
    assert asked == [SEARCH_URL, f"{SEARCH_URL}&startrow=25", f"{SEARCH_URL}&startrow=50"]


def test_search_board_with_a_short_first_page_is_one_request(monkeypatch):
    listings, asked = _fetch_pages(monkeypatch, {0: (200, _results_page(100, 24))})

    assert len(listings) == 24
    assert asked == [SEARCH_URL]


def test_search_board_stops_after_a_short_page(monkeypatch):
    pages = {0: (200, _results_page(100, 25)), 25: (200, _results_page(200, 2))}

    listings, asked = _fetch_pages(monkeypatch, pages)

    assert len(listings) == 27
    assert len(asked) == 2


def test_search_board_that_ignores_startrow_is_not_read_twice(monkeypatch):
    same = (200, _results_page(100, 25))

    listings, asked = _fetch_pages(monkeypatch, {0: same, 25: same, 50: same})

    assert _ids(listings) == list(range(100, 125))
    assert len(asked) == 2


def test_search_board_keeps_what_it_read_when_a_later_page_fails(monkeypatch, caplog):
    pages = {0: (200, _results_page(100, 25)), 25: (503, "")}

    with caplog.at_level(logging.WARNING):
        listings, _ = _fetch_pages(monkeypatch, pages)

    assert len(listings) == 25
    assert "Could not read result page 2" in caplog.text


def test_search_board_with_max_pages_one_reads_only_the_first(monkeypatch):
    _, asked = _fetch_pages(monkeypatch, {0: (200, _results_page(100, 25))}, max_pages=1)

    assert asked == [SEARCH_URL]


def test_search_board_pages_on_from_a_startrow_in_the_url(monkeypatch):
    url = f"{SEARCH_URL}&startrow=50"
    pages = {50: (200, _results_page(300, 25)), 75: (200, _results_page(400, 25))}

    _, asked = _fetch_pages(monkeypatch, pages, url=url, max_pages=2)

    assert asked == [url, f"{SEARCH_URL}&startrow=75"]


def test_page_that_is_not_a_search_is_never_paged(monkeypatch):
    url = "https://jobs.example.com/careers"

    _, asked = _fetch_pages(monkeypatch, {0: (200, _results_page(100, 30))}, url=url)

    assert asked == [url]


# An RSS job feed, as OPG serves at /sitemap.xml: the place is a g:location and also ends the title
RSS_FEED = """<?xml version="1.0" encoding="UTF-8" ?>
<rss version="2.0" xmlns:g="http://base.google.com/ns/1.0"><channel><title></title>
<item><title>Business Analyst (Pickering, ON, CA, L1W 3J2)</title>
  <link>https://jobs.example.com/job/Pickering-Business-Analyst-ON/1001/</link>
  <g:location>Pickering, ON, CA, L1W 3J2</g:location></item>
<item><title>Data &amp; AI Engineer (Contract)</title>
  <link>https://jobs.example.com/job/Toronto-Data-Engineer/1002/</link>
  <g:location>Toronto, ON, CA</g:location></item>
<item><title>Business Analyst again</title>
  <link>https://jobs.example.com/job/Pickering-Business-Analyst-ON/1001/</link></item>
<item><title>No link at all</title></item>
<item><title>QA Analyst</title><link>https://jobs.example.com/job/Remote-QA/1003/</link></item>
</channel></rss>"""
RSS_URL = "https://jobs.example.com/sitemap.xml"


def test_rss_feed_items_become_listings(monkeypatch):
    listings = _fetch_page(monkeypatch, RSS_FEED, url=RSS_URL)

    # Repeated and link-less items are skipped
    assert [j["url"] for j in listings] == [
        "https://jobs.example.com/job/Pickering-Business-Analyst-ON/1001/",
        "https://jobs.example.com/job/Toronto-Data-Engineer/1002/",
        "https://jobs.example.com/job/Remote-QA/1003/",
    ]
    assert [j["location"] for j in listings] == ["Pickering, ON, CA, L1W 3J2", "Toronto, ON, CA", None]


def test_rss_feed_title_loses_only_a_suffix_that_is_the_location(monkeypatch):
    listings = _fetch_page(monkeypatch, RSS_FEED, url=RSS_URL)

    # "(Contract)" is part of the title, "(Pickering, ...)" is the item's location repeated
    assert [j["title"] for j in listings] == ["Business Analyst", "Data & AI Engineer (Contract)", "QA Analyst"]


def test_rss_feed_is_recognised_by_its_content_not_only_the_url(monkeypatch):
    listings = _fetch_page(monkeypatch, RSS_FEED, url="https://jobs.example.com/feed")

    assert len(listings) == 3


def test_rss_feed_listings_carry_no_age_and_no_work_mode(monkeypatch):
    listings = _fetch_page(monkeypatch, RSS_FEED, url=RSS_URL)

    assert all(j.get("posted_days_ago") is None and j["workplace_type"] is None for j in listings)


def test_rss_feed_place_passes_the_location_filter_through_the_ontario_rule():
    from filters import matches_location

    # "ON" counts when ontario is a keyword, so a town name is not needed in location_keywords
    assert matches_location("Oshawa, ON, CA, L1H 8W8", None, ["ontario", "toronto"])


# --- Ashby: listings come from the public posting API; locationId / departmentId from page data

ASHBY_URL = "https://jobs.ashbyhq.com/acme"
VAN, TOR, SEA, CAN = (
    "cd1e06a6-5b0f-4aac-875d-dec4e022255b",
    "ada6a1f9-fadd-42b8-9377-345b9a1059c4",
    "5ea0e0d5-0000-4000-8000-000000000001",
    "5ea0e0d5-0000-4000-8000-000000000002",
)
ENG, PLATFORM, SALES = "0f28eabb-4bd2-46ec-93ff-a00da896af00", "team-platform", "team-sales"


def _ashby_jobs():
    return [
        {"id": "job-1", "title": "Software Engineer I", "location": "Vancouver", "secondaryLocations": [],
         "workplaceType": None, "employmentType": "FullTime", "isListed": True,
         "publishedAt": _utc_days_ago(2).isoformat(), "jobUrl": "https://jobs.ashbyhq.com/acme/job-1"},
        {"id": "job-2", "title": "Enterprise Account Executive", "location": "Remote-Canada",
         "secondaryLocations": [{"location": "Toronto"}, {"location": "Seattle"}],
         "workplaceType": "Remote", "employmentType": "FullTime", "isListed": True,
         "jobUrl": "https://jobs.ashbyhq.com/acme/job-2"},
        {"id": "job-3", "title": "Data Engineer", "location": "Seattle", "secondaryLocations": [],
         "workplaceType": "Hybrid", "employmentType": "Contract", "isListed": True,
         "jobUrl": "https://jobs.ashbyhq.com/acme/job-3"},
        {"id": "job-4", "title": "Unlisted", "location": "Vancouver", "isListed": False,
         "jobUrl": "https://jobs.ashbyhq.com/acme/job-4"},
        {"id": "job-5", "title": "No link", "location": "Vancouver", "isListed": True},
    ]


def _ashby_page_data():
    """What the hosted page loads: the team tree, and each posting's team and places."""
    return {"data": {"jobBoard": {
        "teams": [
            {"id": ENG, "parentTeamId": None},
            {"id": PLATFORM, "parentTeamId": ENG},
            {"id": SALES, "parentTeamId": None},
        ],
        "jobPostings": [
            {"id": "job-1", "teamId": PLATFORM, "locationId": VAN, "secondaryLocations": []},
            {"id": "job-2", "teamId": SALES, "locationId": CAN,
             "secondaryLocations": [{"locationId": TOR}, {"locationId": SEA}]},
            {"id": "job-3", "teamId": ENG, "locationId": SEA, "secondaryLocations": []},
        ],
    }}}


class _AshbyClient:
    def __init__(self, page_status=200, page_body=None, api_status=200):
        self.requests = []
        self.page_status, self.api_status = page_status, api_status
        self.page_body = _ashby_page_data() if page_body is None else page_body

    def __enter__(self):
        return self

    def __exit__(self, *_):
        pass

    def request_with_backoff(self, method, url, **kwargs):
        self.requests.append((method, url))
        if method == "POST":
            return SimpleNamespace(status_code=self.page_status, json=lambda: self.page_body)
        return SimpleNamespace(status_code=self.api_status, json=lambda: {"jobs": _ashby_jobs()})


def _fetch_ashby(monkeypatch, facets=None, ignored=None, **client_kwargs):
    client = _AshbyClient(**client_kwargs)
    monkeypatch.setattr(normalize, "StealthClient", lambda proxy_url=None: client)
    monkeypatch.setattr(normalize, "jitter_sleep", lambda *_a, **_k: None)
    listings = normalize.fetch_board_listings(ASHBY_URL, facets=facets, ignored_facets=ignored)
    return listings, client


def _ashby_ids(listings):
    return [item["url"].rsplit("/", 1)[1] for item in listings]


def test_ashby_lists_every_listed_posting_from_the_public_api(monkeypatch):
    listings, client = _fetch_ashby(monkeypatch)

    # Unlisted postings and ones with no link are left out; secondary places join the location
    assert _ashby_ids(listings) == ["job-1", "job-2", "job-3"]
    assert [j["title"] for j in listings][:2] == ["Software Engineer I", "Enterprise Account Executive"]
    assert [j["location"] for j in listings] == ["Vancouver", "Remote-Canada | Toronto | Seattle", "Seattle"]
    assert [j["workplace_type"] for j in listings] == [None, "Remote", "Hybrid"]
    assert [j["posted_days_ago"] for j in listings] == [2, None, None]
    # No ID filter asked for, so the hosted page's data is never requested
    assert client.requests == [("GET", "https://api.ashbyhq.com/posting-api/job-board/acme")]


def test_ashby_location_id_matches_a_primary_or_a_secondary_place(monkeypatch):
    # TOR is only a secondary place of job-2; ids are compared without regard to case
    listings, _ = _fetch_ashby(monkeypatch, facets={"locationId": [VAN.upper(), TOR]})

    assert _ashby_ids(listings) == ["job-1", "job-2"]


def test_ashby_department_id_includes_the_teams_below_it(monkeypatch):
    # job-1's team is a sub-team of Engineering, job-3's is Engineering itself
    listings, _ = _fetch_ashby(monkeypatch, facets={"departmentId": [ENG]})

    assert _ashby_ids(listings) == ["job-1", "job-3"]


def test_ashby_employment_type_and_work_mode_come_from_the_api_fields(monkeypatch):
    hybrid, client = _fetch_ashby(monkeypatch, facets={"workplaceType": ["hybrid"]})
    full_time, _ = _fetch_ashby(monkeypatch, facets={"employmentType": ["FullTime"]})

    assert _ashby_ids(hybrid) == ["job-3"]
    assert _ashby_ids(full_time) == ["job-1", "job-2"]
    # These need nothing from the hosted page
    assert [m for m, _ in client.requests] == ["GET"]


def test_ashby_a_posting_must_pass_every_key_but_only_one_value_of_each(monkeypatch):
    # Vancouver or Seattle, and full time: job-3 is in Seattle but is a contract
    listings, _ = _fetch_ashby(monkeypatch, facets={"locationId": [VAN, SEA], "employmentType": ["FullTime"]})
    assert _ashby_ids(listings) == ["job-1", "job-2"]

    # job-1 states no work mode, so a work mode filter does not let it through
    listings, _ = _fetch_ashby(monkeypatch, facets={"locationId": [VAN, TOR], "workplaceType": ["Hybrid"]})
    assert listings == []


def test_ashby_a_facet_key_it_has_no_filter_for_is_reported_and_skipped(monkeypatch):
    ignored = []

    listings, _ = _fetch_ashby(monkeypatch, facets={"teamId": ["x"], "workplaceType": ["Remote"]}, ignored=ignored)

    assert ignored == ["teamId"]
    assert _ashby_ids(listings) == ["job-2"]


@pytest.mark.parametrize(
    "client_kwargs",
    [{"page_status": 500}, {"page_status": 200, "page_body": {"errors": [{"message": "Cannot query field"}]}}],
)
def test_ashby_unavailable_page_data_reports_the_id_filters_and_keeps_the_others(
    monkeypatch, caplog, client_kwargs
):
    ignored = []

    with caplog.at_level(logging.WARNING, logger="normalize"):
        listings, _ = _fetch_ashby(
            monkeypatch,
            facets={"locationId": [VAN], "departmentId": [ENG], "workplaceType": ["Hybrid"]},
            ignored=ignored,
            **client_kwargs,
        )

    # The caller learns the board was not filtered by place; the work mode filter still applied
    assert ignored == ["locationId", "departmentId"]
    assert _ashby_ids(listings) == ["job-3"]
    assert "acme" in caplog.text


def test_ashby_unavailable_page_data_raises_when_the_caller_cannot_be_told(monkeypatch):
    with pytest.raises(RuntimeError, match="filter data unavailable"):
        _fetch_ashby(monkeypatch, facets={"locationId": [VAN]}, page_status=500)


def test_ashby_api_error_status_raises(monkeypatch):
    with pytest.raises(RuntimeError, match="Ashby discovery failed"):
        _fetch_ashby(monkeypatch, api_status=404)


def test_ashby_a_loop_in_the_team_tree_does_not_hang(monkeypatch):
    body = _ashby_page_data()
    body["data"]["jobBoard"]["teams"] = [
        {"id": ENG, "parentTeamId": PLATFORM},
        {"id": PLATFORM, "parentTeamId": ENG},
    ]

    listings, _ = _fetch_ashby(monkeypatch, facets={"departmentId": [ENG]}, page_body=body)

    assert _ashby_ids(listings) == ["job-1", "job-3"]


@pytest.mark.parametrize(
    "url, expected",
    [
        ("https://jobs.ashbyhq.com/acme", True),
        ("https://JOBS.ASHBYHQ.COM/acme/", True),
        ("https://jobs.lever.co/acme", False),
        ("https://example.com/jobs.ashbyhq.com", False),
    ],
)
def test_is_ashby_board(url, expected):
    assert normalize.is_ashby_board(url) is expected
