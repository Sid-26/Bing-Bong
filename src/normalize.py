from __future__ import annotations

import logging
import re
from typing import Any
from urllib.parse import urljoin, urlparse

from bs4 import BeautifulSoup

from http_client import StealthClient, jitter_sleep
from utils import days_since, location_from_job_url, workday_posted_days

logger = logging.getLogger(__name__)

# A path that looks like one job posting (/job/<title>/<id>/). Board pages also link to
# categories (/go/AML/123/), search and pagination links and site navigation: those are
# not postings, and the link text alone ("AML", "Data") can match a title keyword
JOB_LINK_RE = re.compile(
    r"/(?:jobs?|jobdetail|job-detail|postings?|positions?|openings?|vacanc(?:y|ies)|requisitions?)/",
    re.IGNORECASE,
)


def _facet_names(tree: object) -> set[str]:
    """Every facetParameter name in a Workday search response's "facets" tree, nested groups included."""
    names: set[str] = set()
    stack = [tree]
    while stack:
        node = stack.pop()
        if isinstance(node, dict):
            if node.get("facetParameter"):
                names.add(node["facetParameter"])
            stack.extend(node.get("values") or [])
        elif isinstance(node, list):
            stack.extend(node)
    return names


# Ashby (jobs.ashbyhq.com/<board>). The board page is a JavaScript shell with no posting
# links, so listings come from Ashby's public posting API. The filters of a board URL (the
# query string a real career-site filter produces) go in facets under the same names:
#   employmentType, workplaceType   fields of that API, e.g. "FullTime", "Hybrid"
#   locationId, departmentId        known only to the data the hosted page itself loads (an
#                                   undocumented endpoint), so they cost one more request
SEARCH_PAGE_SIZE = 25  # results on one SuccessFactors search page

ASHBY_HOST = "jobs.ashbyhq.com"
ASHBY_API_URL = "https://api.ashbyhq.com/posting-api/job-board/{board}"
ASHBY_PAGE_DATA_URL = "https://jobs.ashbyhq.com/api/non-user-graphql?op=ApiJobBoardWithTeams"
ASHBY_PAGE_DATA_QUERY = (
    "query ApiJobBoardWithTeams($organizationHostedJobsPageName: String!) { "
    "jobBoard: jobBoardWithTeams(organizationHostedJobsPageName: $organizationHostedJobsPageName) { "
    "teams { id parentTeamId } "
    "jobPostings { id teamId locationId secondaryLocations { locationId } } } }"
)
ASHBY_ID_FACETS = ("locationId", "departmentId")
ASHBY_FIELD_FACETS = ("employmentType", "workplaceType")


def is_ashby_board(board_url: str) -> bool:
    return urlparse(board_url).netloc.lower() == ASHBY_HOST


def _ashby_page_data(client: StealthClient, board: str) -> dict[str, dict[str, set[str]]]:
    """
    {posting id: {"locationId": {...}, "departmentId": {...}}} (ids lowercased) from the data
    the hosted board page loads. A posting is in a location when it is its primary or a
    secondary one, and in a department when its team is that department or sits below it.
    Raises when the endpoint does not answer with the board.
    """
    resp = client.request_with_backoff(
        "POST",
        ASHBY_PAGE_DATA_URL,
        json={
            "operationName": "ApiJobBoardWithTeams",
            "variables": {"organizationHostedJobsPageName": board},
            "query": ASHBY_PAGE_DATA_QUERY,
        },
        headers={"Content-Type": "application/json", "Accept": "application/json"},
    )
    body = resp.json() if resp.status_code == 200 else {}
    data = (body.get("data") or {}).get("jobBoard")
    if body.get("errors") or not data:
        raise RuntimeError(f"Ashby filter data unavailable ({resp.status_code}): {board}")

    parent = {t["id"]: t.get("parentTeamId") for t in data.get("teams") or [] if t.get("id")}
    page_data: dict[str, dict[str, set[str]]] = {}
    for posting in data.get("jobPostings") or []:
        if not posting.get("id"):
            continue
        teams: set[str] = set()
        team = posting.get("teamId")
        while team and team not in teams:  # the set also ends a loop in the data
            teams.add(team)
            team = parent.get(team)
        places = [posting.get("locationId")] + [
            s.get("locationId") for s in posting.get("secondaryLocations") or [] if isinstance(s, dict)
        ]
        page_data[posting["id"]] = {
            "locationId": {p.lower() for p in places if p},
            "departmentId": {t.lower() for t in teams},
        }
    return page_data


def _ashby_matches(
    job: dict[str, object],
    wanted: dict[str, set[str]],
    page_data: dict[str, dict[str, set[str]]] | None,
) -> bool:
    """True when the posting passes every filter (all keys must match, any one value per key)."""
    for key, values in wanted.items():
        if key in ASHBY_ID_FACETS:
            have = ((page_data or {}).get(str(job.get("id"))) or {}).get(key, set())
            if not have & values:
                return False
        elif str(job.get(key) or "").strip().lower() not in values:
            return False
    return True


def _ashby_listings(
    client: StealthClient,
    board: str,
    facets: dict[str, list[str]] | None,
    ignored_facets: list[str] | None,
) -> list[dict[str, str | int | None]]:
    """
    Every listed posting of an Ashby board that passes facets (the whole board comes in one
    response, so max_pages does not apply). Facet keys Ashby has no such filter for are
    skipped, and so are locationId and departmentId when the page data is unavailable; both
    are appended to ignored_facets so the caller can tell the board was not filtered by
    them. With no ignored_facets list a page data failure raises instead.
    """
    resp = client.request_with_backoff("GET", ASHBY_API_URL.format(board=board))
    if resp.status_code != 200:
        raise RuntimeError(f"Ashby discovery failed ({resp.status_code}): {board}")
    jobs = [
        j
        for j in resp.json().get("jobs") or []
        if j.get("jobUrl") and j.get("isListed") is not False
    ]

    wanted: dict[str, set[str]] = {}
    for key, values in (facets or {}).items():
        name = next(
            (k for k in ASHBY_ID_FACETS + ASHBY_FIELD_FACETS if k.lower() == str(key).lower()),
            None,
        )
        if name is None:
            if ignored_facets is not None:
                ignored_facets.append(key)
            continue
        chosen = {
            str(v).strip().lower()
            for v in (values if isinstance(values, (list, tuple)) else [values])
            if v and str(v).strip()
        }
        if chosen:
            wanted[name] = chosen

    page_data = None
    if any(key in wanted for key in ASHBY_ID_FACETS):
        try:
            page_data = _ashby_page_data(client, board)
        except Exception as exc:
            if ignored_facets is None:
                raise
            logger.warning("Ashby filter data unavailable for %s (%s)", board, exc)
            for key in ASHBY_ID_FACETS:
                if wanted.pop(key, None) is not None:
                    ignored_facets.append(key)

    listings: list[dict[str, str | int | None]] = []
    for job in jobs:
        if not _ashby_matches(job, wanted, page_data):
            continue
        places = [job.get("location")] + [
            s.get("location") for s in job.get("secondaryLocations") or [] if isinstance(s, dict)
        ]
        listings.append(
            {
                "url": job["jobUrl"],
                "title": job.get("title"),
                "location": " | ".join(dict.fromkeys(str(p).strip() for p in places if p and str(p).strip()))
                or None,
                "workplace_type": job.get("workplaceType"),
                "posted_days_ago": days_since(job.get("publishedAt")),
            }
        )
    return listings


def _rss_listings(items: Any) -> list[dict[str, str | None]]:
    """
    Listings from the <item>s of an RSS job feed (OPG serves one at /sitemap.xml). The link
    is the posting and a <location> (Google Base's g:location) is where it is. Such feeds
    often repeat the place in the title, as "Business Analyst (Pickering, ON, CA, L1W 3J2)":
    that suffix is dropped, only when it is the item's location, so the title filter sees
    just the title. Items with no http link, and repeated links, are skipped. A feed shows
    no posting date, so these are aged from the posting page.
    """
    listings: list[dict[str, str | None]] = []
    seen: set[str] = set()
    for item in items:
        link_tag = item.find("link")
        href = link_tag.get_text(strip=True) if link_tag else ""
        if not href.startswith("http") or href in seen:
            continue
        seen.add(href)
        title_tag, place_tag = item.find("title"), item.find("location")
        title = title_tag.get_text(strip=True) if title_tag else ""
        place = place_tag.get_text(strip=True) if place_tag else ""
        if place and title.endswith(f"({place})"):
            title = title[: -(len(place) + 2)].rstrip()
        listings.append(
            {"url": href, "title": title or None, "location": place or None, "workplace_type": None}
        )
    return listings


def _job_link_listings(page_url: str, anchors: Any) -> list[dict[str, str | None]]:
    """Listings from the links on a search page that look like job postings."""
    listings: list[dict[str, str | None]] = []
    seen: set[str] = set()
    for a in anchors:
        href = urljoin(page_url, a["href"])
        text = (a.get_text(" ", strip=True) or a.get("aria-label") or "").strip()
        if not href.startswith("http") or not text or href in seen:
            continue
        if not JOB_LINK_RE.search(urlparse(href).path):
            continue
        seen.add(href)
        # These pages show no location text, but the posting link usually carries one
        listings.append(
            {
                "url": href,
                "title": text,
                "location": location_from_job_url(href),
                "workplace_type": None,
            }
        )
    return listings


def _search_page_url(board_url: str, offset: int) -> str:
    """The search URL for the results from this offset on, its other parameters untouched."""
    parts = urlparse(board_url)
    params = [p for p in parts.query.split("&") if p and not p.startswith("startrow=")]
    return parts._replace(query="&".join([*params, f"startrow={offset}"])).geturl()


def _later_search_pages(
    client: Any, board_url: str, first_page: list[dict[str, str | None]], max_pages: int
) -> list[dict[str, str | None]]:
    """
    Postings on the result pages after the first, up to max_pages pages in all. SuccessFactors
    shows SEARCH_PAGE_SIZE results a page and takes the offset as startrow; its "next page"
    links are not on every board, so a full page is what says there may be more. Stops at
    a page that is not full or adds nothing. A later page that cannot be read is logged and
    ends the paging, keeping what was already read.
    """
    found: list[dict[str, str | None]] = []
    seen = {job["url"] for job in first_page}
    last_page = first_page
    given = re.search(r"[?&]startrow=(\d+)", board_url)
    start = int(given.group(1)) if given else 0

    for page_num in range(1, max_pages):
        if len(last_page) < SEARCH_PAGE_SIZE:
            break
        url = _search_page_url(board_url, start + page_num * SEARCH_PAGE_SIZE)
        try:
            resp = client.request_with_backoff("GET", url)
            if resp.status_code != 200:
                raise RuntimeError(f"status {resp.status_code}")
        except Exception as exc:
            logger.warning(
                "Could not read result page %d of %s (%s); keeping the postings already read",
                page_num + 1,
                board_url,
                exc,
            )
            break
        soup = BeautifulSoup(resp.text, "html.parser")
        last_page = _job_link_listings(url, soup.find_all("a", href=True))
        fresh = [job for job in last_page if job["url"] not in seen]
        if not fresh:
            break
        seen.update(job["url"] for job in fresh)
        found += fresh
    return found


def fetch_board_listings(
    board_url: str,
    max_pages: int = 5,
    proxy_url: str | None = None,
    facets: dict[str, list[str]] | None = None,
    search_text: str | None = None,
    ignored_facets: list[str] | None = None,
) -> list[dict[str, str | int | None]]:
    """
    Fetch raw job listings (url, title, location, workplace_type, posted_days_ago) once
    per board. posted_days_ago is the posting's age in whole UTC days when the listing
    shows one (Greenhouse updated_at, Lever createdAt, Ashby publishedAt, Workday postedOn) and None
    otherwise (generic HTML boards carry no date).
    max_pages: result pages to read, on Workday (20 postings each) and on search pages
    (a /search URL, SEARCH_PAGE_SIZE postings each). Other boards are one response.
    Workday and Ashby only (all three are ignored for other ATSs), so the board filters
    before we do:
    facets: filters keyed by the URL parameter name, with a list of values.
        Workday (appliedFacets), e.g. {"locations": ["aea8255cf45601177996966c5aa70000"]}.
        Keys are tenant-specific (locations, locationCountry, Country, Location_Country, ...):
        copy them from the query string a real career-site filter produces. board_url must
        not carry a ?query, since posting links are built as board_url + externalPath.
        Ashby, e.g. {"locationId": ["<id>"], "workplaceType": ["Hybrid"]}: locationId,
        departmentId, employmentType and workplaceType, copied the same way. A posting must
        pass every key and match any one of a key's values; a location is matched on its
        primary or a secondary place, a department on its team or any team below it.
    search_text: Workday's own free-text search box.
    ignored_facets: Workday silently ignores a facet key the board does not have, and then
        returns every posting. When a list is passed, the facet keys that are not one of the
        board's own filters (read from the search response) are added to it, so the caller
        can tell the board was not filtered. Nothing is added when the response lists no
        filters at all (cannot tell). Ashby adds the keys it has no filter for, and
        locationId / departmentId when Ashby's page data could not be read.
    """
    parsed = urlparse(board_url)
    host = parsed.netloc.lower()
    parts = [p for p in parsed.path.split("/") if p]

    with StealthClient(proxy_url=proxy_url) as client:
        # 1. Greenhouse
        if "greenhouse.io" in host and parts:
            resp = client.request_with_backoff(
                "GET", f"https://boards-api.greenhouse.io/v1/boards/{parts[0]}/jobs"
            )
            if resp.status_code == 200:
                return [
                    {
                        "url": j["absolute_url"],
                        "title": j.get("title"),
                        "location": (j.get("location") or {}).get("name"),
                        "workplace_type": None,
                        "posted_days_ago": days_since(j.get("updated_at")),
                    }
                    for j in resp.json().get("jobs", [])
                    if j.get("absolute_url")
                ]

        # 2. Lever (US & EU)
        if host in {"jobs.lever.co", "jobs.eu.lever.co"} and parts:
            api_host = "api.eu.lever.co" if ".eu." in host else "api.lever.co"
            resp = client.request_with_backoff(
                "GET", f"https://{api_host}/v0/postings/{parts[0]}?mode=json"
            )
            if resp.status_code == 200:
                return [
                    {
                        "url": j["hostedUrl"],
                        "title": j.get("text"),
                        "location": (j.get("categories") or {}).get("location"),
                        "workplace_type": j.get("workplaceType"),
                        "posted_days_ago": days_since(j.get("createdAt")),
                    }
                    for j in resp.json()
                    if j.get("hostedUrl")
                ]

        # 3. Workday CXS (paginated POST, max 20 per page)
        if "myworkdayjobs.com" in host and parts:
            tenant = host.split(".")[0]
            site = parts[-1]
            base_url = board_url.rstrip("/")

            client.request_with_backoff("GET", board_url)
            jitter_sleep(0.8, 2.0)

            api_url = f"{parsed.scheme}://{host}/wday/cxs/{tenant}/{site}/jobs"
            listings: list[dict[str, str | int | None]] = []
            total: int | None = None

            for page_num in range(max_pages):
                offset = page_num * 20
                if total is not None and offset >= total:
                    break

                resp = client.request_with_backoff(
                    "POST",
                    api_url,
                    json={
                        "appliedFacets": facets or {},
                        "limit": 20,
                        "offset": offset,
                        "searchText": (search_text or "").strip(),
                    },
                    headers={"Content-Type": "application/json", "Accept": "application/json"},
                )
                if resp.status_code != 200:
                    if page_num == 0:
                        raise RuntimeError(f"Workday discovery failed: {board_url}")
                    break

                payload = resp.json()
                if page_num == 0:
                    total = payload.get("total", 0)
                    if ignored_facets is not None and facets:
                        known = _facet_names(payload.get("facets"))
                        if known:
                            ignored_facets.extend(key for key in facets if key not in known)

                postings = payload.get("jobPostings") or []
                if not postings:
                    break

                for p in postings:
                    ext_path = p.get("externalPath")
                    if ext_path:
                        listings.append(
                            {
                                "url": f"{base_url}{ext_path}",
                                "title": p.get("title"),
                                "location": p.get("locationsText"),
                                "workplace_type": None,
                                "posted_days_ago": workday_posted_days(p.get("postedOn")),
                            }
                        )

                if len(postings) < 20:
                    break
                jitter_sleep(1.2, 3.2)

            return listings

        # 4. Oracle Recruiting Cloud
        if "oraclecloud.com" in host and "sites" in parts:
            site_idx = parts.index("sites")
            if site_idx + 1 < len(parts):
                site_num = parts[site_idx + 1]
                api_url = (
                    f"{parsed.scheme}://{host}/hcmRestApi/resources/latest/"
                    f"recruitingCEJobRequisitions?onlyData=true"
                    f"&expand=requisitionList.secondaryLocations"
                    f"&finder=findReqs;siteNumber={site_num},limit=50,offset=0"
                )
                resp = client.request_with_backoff("GET", api_url)
                if resp.status_code == 200:
                    items = resp.json().get("items") or []
                    req_list = items[0].get("requisitionList", []) if items else []
                    oracle_listings: list[dict[str, str | None]] = []
                    for r in req_list:
                        if not r.get("Id"):
                            continue
                        sec_locs = [
                            loc.get("Name")
                            for loc in (r.get("secondaryLocations") or [])
                            if isinstance(loc, dict) and loc.get("Name")
                        ]
                        all_locs = [r.get("PrimaryLocation"), *sec_locs]
                        combined_loc = " | ".join(
                            dict.fromkeys(str(l).strip() for l in all_locs if l)
                        ) or None
                        oracle_listings.append(
                            {
                                "url": f"{parsed.scheme}://{host}/hcmUI/CandidateExperience/en/sites/{site_num}/job/{r['Id']}",
                                "title": r.get("Title"),
                                "location": combined_loc,
                                "workplace_type": r.get("WorkplaceType"),
                            }
                        )
                    return oracle_listings

        # 5. Ashby
        if host == ASHBY_HOST and parts:
            return _ashby_listings(client, parts[0], facets, ignored_facets)

        # 6. SuccessFactors / SSR HTML, XML sitemap or RSS job feed
        resp = client.request_with_backoff("GET", board_url)
        if resp.status_code != 200:
            raise RuntimeError(f"Board discovery failed ({resp.status_code}): {board_url}")

        if board_url.endswith(".xml") or "<urlset" in resp.text[:500] or "<rss" in resp.text[:500]:
            soup = BeautifulSoup(resp.text, "xml")
            rss_items = soup.find_all("item")
            if rss_items:
                return _rss_listings(rss_items)
            seen_xml: set[str] = set()
            xml_listings: list[dict[str, str | None]] = []
            for loc in soup.find_all("loc"):
                href = loc.get_text(strip=True)
                if not href.startswith("http") or href in seen_xml:
                    continue
                seen_xml.add(href)
                slug_title = urlparse(href).path.replace("-", " ").replace("_", " ")
                xml_listings.append(
                    {"url": href, "title": slug_title, "location": None, "workplace_type": None}
                )
            return xml_listings

        soup = BeautifulSoup(resp.text, "html.parser")
        anchors = soup.find_all("a", href=True)
        if len(anchors) < 3:
            raise RuntimeError(f"Board looks like an empty JS shell: {board_url}")

        html_listings = _job_link_listings(board_url, anchors)
        if "/search" in urlparse(board_url).path:
            html_listings += _later_search_pages(client, board_url, html_listings, max_pages)

        if not html_listings:
            logger.warning(
                "No job-like links on %s (%d links on the page): its jobs may load with "
                "JavaScript, or it has no openings",
                board_url,
                len(anchors),
            )
        return html_listings