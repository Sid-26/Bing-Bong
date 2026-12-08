from __future__ import annotations

import logging
import re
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
    shows one (Greenhouse updated_at, Lever createdAt, Workday postedOn) and None
    otherwise (generic HTML boards carry no date).
    Workday only (both ignored for other ATSs), so Workday filters before we do:
    facets: appliedFacets keyed by the URL parameter name, with a list of ids,
        e.g. {"locations": ["aea8255cf45601177996966c5aa70000"]}. Keys are tenant-specific
        (locations, locationCountry, Country, Location_Country, ...): copy them from the
        query string a real career-site filter produces. board_url must not carry a
        ?query, since posting links are built as board_url + externalPath.
    search_text: Workday's own free-text search box.
    ignored_facets: Workday silently ignores a facet key the board does not have, and then
        returns every posting. When a list is passed, the facet keys that are not one of the
        board's own filters (read from the search response) are added to it, so the caller
        can tell the board was not filtered. Nothing is added when the response lists no
        filters at all (cannot tell).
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

        # 5. SuccessFactors / SSR HTML or XML sitemap
        resp = client.request_with_backoff("GET", board_url)
        if resp.status_code != 200:
            raise RuntimeError(f"Board discovery failed ({resp.status_code}): {board_url}")

        if board_url.endswith(".xml") or "<urlset" in resp.text[:500]:
            soup = BeautifulSoup(resp.text, "xml")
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

        seen_html: set[str] = set()
        html_listings: list[dict[str, str | None]] = []
        for a in anchors:
            href = urljoin(board_url, a["href"])
            text = (a.get_text(" ", strip=True) or a.get("aria-label") or "").strip()
            if not href.startswith("http") or not text or href in seen_html:
                continue
            if not JOB_LINK_RE.search(urlparse(href).path):
                continue
            seen_html.add(href)
            # These pages show no location text, but the posting link usually carries one
            html_listings.append(
                {
                    "url": href,
                    "title": text,
                    "location": location_from_job_url(href),
                    "workplace_type": None,
                }
            )

        if not html_listings:
            logger.warning(
                "No job-like links on %s (%d links on the page): its jobs may load with "
                "JavaScript, or it has no openings",
                board_url,
                len(anchors),
            )
        return html_listings