from __future__ import annotations

import html
import json
import re
from datetime import datetime
from typing import Any
from urllib.parse import urlparse

from bs4 import BeautifulSoup

from http_client import StealthClient
from utils import location_from_job_url, posted_iso_date


def html_to_text(raw_html: str | None) -> str | None:
    if not raw_html:
        return None
    unescaped = html.unescape(raw_html)
    text = BeautifulSoup(unescaped, "html.parser").get_text("\n", strip=True)
    return re.sub(r"\n{3,}", "\n\n", text)


def parse_json_ld(page_html: str, url: str, method: str) -> dict[str, Any] | None:
    soup = BeautifulSoup(page_html, "html.parser")

    for tag in soup.find_all("script", attrs={"type": "application/ld+json"}):
        if not tag.string:
            continue
        try:
            data = json.loads(tag.string)
        except json.JSONDecodeError:
            continue

        nodes = data if isinstance(data, list) else data.get("@graph", [data])
        for node in nodes:
            if not isinstance(node, dict):
                continue
            node_type = node.get("@type")
            is_job = node_type == "JobPosting" or (
                isinstance(node_type, list) and "JobPosting" in node_type
            )
            if not is_job or not node.get("title"):
                continue

            locs = node.get("jobLocation")
            if isinstance(locs, dict):
                locs = [locs]
            loc_strings: list[str] = []
            for loc in locs or []:
                if not isinstance(loc, dict):
                    continue
                addr = loc.get("address")
                if isinstance(addr, dict):
                    parts = [
                        addr.get("addressLocality"),
                        addr.get("addressRegion"),
                        addr.get("addressCountry"),
                    ]
                    joined = ", ".join(str(p) for p in parts if p)
                    if joined:
                        loc_strings.append(joined)
                elif isinstance(addr, str) and addr.strip():
                    loc_strings.append(addr.strip())
            location = " | ".join(dict.fromkeys(loc_strings)) or None

            ident = node.get("identifier")
            req_id = ident.get("value") if isinstance(ident, dict) else ident

            return {
                "method": method,
                "url": url,
                "title": node.get("title"),
                "req_id": str(req_id) if req_id else None,
                "location": location,
                "workplace_type": node.get("jobLocationType"),
                "employment_type": node.get("employmentType"),
                "posted_date": node.get("datePosted"),
                "description": html_to_text(node.get("description")),
            }

    return None


def _page_posted_date(soup: BeautifulSoup) -> str | None:
    """
    The date a page without JSON-LD states in <meta itemprop="datePosted">, as YYYY-MM-DD.
    SuccessFactors writes it as "Mon Dec 28 02:00:00 UTC 2026"; ISO dates are read too.
    None when the tag is missing or unreadable, so the posting is not dropped for age.
    """
    tag = soup.find("meta", attrs={"itemprop": "datePosted"})
    content = str(tag.get("content") or "").strip() if tag else ""
    try:
        return datetime.strptime(content, "%a %b %d %H:%M:%S UTC %Y").date().isoformat()
    except ValueError:
        return posted_iso_date(content)


def parse_visible_text(page_html: str, url: str, method: str = "stealth_html") -> dict[str, Any]:
    soup = BeautifulSoup(page_html, "html.parser")
    posted_date = _page_posted_date(soup)
    for junk in soup(["script", "style", "noscript", "nav", "header", "footer"]):
        junk.decompose()

    h1 = soup.find("h1")
    title = (
        h1.get_text(" ", strip=True)
        if h1
        else (soup.title.string.strip() if soup.title and soup.title.string else None)
    )
    main = soup.find("main") or soup.find("article") or soup.body
    body_text = main.get_text("\n", strip=True) if main else ""
    body_text = re.sub(r"\n{3,}", "\n\n", body_text)

    return {
        "method": method,
        "url": url,
        "title": title,
        "req_id": None,
        "location": None,
        "workplace_type": None,
        "employment_type": None,
        "posted_date": posted_date,
        "description": body_text,
    }


def extract_backend_api(url: str, client: StealthClient) -> dict[str, Any] | None:
    parsed = urlparse(url)
    host = parsed.netloc.lower()
    parts = [p for p in parsed.path.split("/") if p]

    # 1. Greenhouse public JSON API
    if "greenhouse.io" in host and "jobs" in parts:
        idx = parts.index("jobs")
        if idx >= 1 and idx + 1 < len(parts):
            token, job_id = parts[idx - 1], parts[idx + 1]
            api_url = f"https://boards-api.greenhouse.io/v1/boards/{token}/jobs/{job_id}"
            resp = client.request_with_backoff("GET", api_url)
            if resp.status_code == 200:
                data = resp.json()
                return {
                    "method": "greenhouse_api",
                    "url": url,
                    "title": data.get("title"),
                    "req_id": str(data.get("id")) if data.get("id") else None,
                    "location": (data.get("location") or {}).get("name"),
                    "workplace_type": None,
                    "employment_type": None,
                    "posted_date": data.get("updated_at"),
                    "description": html_to_text(data.get("content")),
                }

    # 2. Lever public JSON API (US & EU)
    if host in {"jobs.lever.co", "jobs.eu.lever.co"} and len(parts) >= 2:
        site, job_id = parts[0], parts[1]
        api_host = "api.eu.lever.co" if ".eu." in host else "api.lever.co"
        api_url = f"https://{api_host}/v0/postings/{site}/{job_id}?mode=json"
        resp = client.request_with_backoff("GET", api_url)
        if resp.status_code == 200:
            data = resp.json()
            cats = data.get("categories") or {}
            return {
                "method": "lever_api",
                "url": url,
                "title": data.get("text"),
                "req_id": data.get("id"),
                "location": cats.get("location"),
                "workplace_type": data.get("workplaceType"),
                "employment_type": cats.get("commitment"),
                "posted_date": posted_iso_date(data.get("createdAt")),
                "description": data.get("descriptionPlain") or html_to_text(data.get("description")),
            }

    # 3. Workday CXS backend JSON endpoint
    if "myworkdayjobs.com" in host and "job" in parts:
        job_idx = parts.index("job")
        if job_idx >= 1:
            tenant = host.split(".")[0]
            site = parts[job_idx - 1]
            external_path = "/" + "/".join(parts[job_idx:])
            api_url = f"{parsed.scheme}://{host}/wday/cxs/{tenant}/{site}{external_path}"
            resp = client.request_with_backoff(
                "GET",
                api_url,
                headers={"Accept": "application/json"},
            )
            if resp.status_code == 200:
                info = resp.json().get("jobPostingInfo") or {}
                if info.get("title"):
                    all_locs = [info.get("location"), *(info.get("additionalLocations") or [])]
                    combined_loc = " | ".join(
                        dict.fromkeys(str(l).strip() for l in all_locs if l)
                    ) or None
                    return {
                        "method": "workday_cxs",
                        "url": url,
                        "title": info.get("title"),
                        "req_id": info.get("jobReqId"),
                        "location": combined_loc,
                        "workplace_type": info.get("remoteType"),
                        "employment_type": info.get("timeType"),
                        "posted_date": info.get("startDate"),
                        "description": html_to_text(info.get("jobDescription")),
                    }

    # 4. Oracle Recruiting Cloud HCM REST API
    if "oraclecloud.com" in host and "job" in parts and "sites" in parts:
        site_idx = parts.index("sites")
        job_idx = parts.index("job")
        if site_idx + 1 < len(parts) and job_idx + 1 < len(parts):
            site_num = parts[site_idx + 1]
            job_id = parts[job_idx + 1]
            api_url = (
                f"{parsed.scheme}://{host}/hcmRestApi/resources/latest/"
                f"recruitingCEJobRequisitionDetails?expand=all&onlyData=true"
                f'&finder=ById;Id="{job_id}",siteNumber={site_num}'
            )
            resp = client.request_with_backoff("GET", api_url)
            if resp.status_code == 200:
                items = resp.json().get("items") or []
                if items:
                    item = items[0]
                    html_parts = [
                        item.get(k)
                        for k in (
                            "ExternalDescriptionStr",
                            "ExternalResponsibilitiesStr",
                            "ExternalQualificationsStr",
                            "CorporateDescriptionStr",
                        )
                        if item.get(k)
                    ]
                    other_locs = [
                        loc.get("Name")
                        for loc in (item.get("secondaryLocations") or [])
                        if isinstance(loc, dict) and loc.get("Name")
                    ]
                    all_locs = [item.get("PrimaryLocation"), *other_locs]
                    combined_loc = " | ".join(
                        dict.fromkeys(str(l).strip() for l in all_locs if l)
                    ) or None
                    return {
                        "method": "oracle_hcm",
                        "url": url,
                        "title": item.get("Title"),
                        "req_id": str(item.get("Id") or item.get("RequisitionNumber") or ""),
                        "location": combined_loc,
                        "workplace_type": item.get("WorkplaceType"),
                        "employment_type": item.get("JobSchedule"),
                        "posted_date": item.get("ExternalPostedStartDate"),
                        "description": html_to_text("\n".join(html_parts)),
                    }

    return None


def extract_direct_stealth(url: str, client: StealthClient) -> dict[str, Any] | None:
    try:
        resp = client.request_with_backoff("GET", url)
    except Exception:
        return None

    if resp.status_code != 200:
        return None

    parsed = parse_json_ld(resp.text, url, method="stealth_jsonld")
    if parsed:
        return parsed

    if any(marker in resp.text for marker in ('itemprop="description"', "jobdescription", "phApp")):
        candidate = parse_visible_text(resp.text, url, method="stealth_html")
        if candidate.get("title") and len(candidate.get("description") or "") > 250:
            return candidate

    return None


def extract_job(
    url: str,
    proxy_url: str | None = None,
    deadline: float | None = None,
) -> dict[str, Any]:
    """deadline is an absolute time.monotonic() value; HTTP work raises TimeoutError past it."""
    with StealthClient(proxy_url=proxy_url, deadline=deadline) as client:
        backend = extract_backend_api(url, client)
        if backend:
            return backend

        direct = extract_direct_stealth(url, client)
        if direct:
            # Pages with no location text (SuccessFactors): fall back to the one in the link
            if not direct.get("location"):
                direct["location"] = location_from_job_url(url)
            return direct

    raise RuntimeError(f"HTTP extraction failed (likely JS-only or blocked): {url}")