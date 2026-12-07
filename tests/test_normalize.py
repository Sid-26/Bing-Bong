from types import SimpleNamespace

import normalize

WORKDAY_URL = "https://rbc.wd3.myworkdayjobs.com/en-US/RBCGLOBAL1"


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
