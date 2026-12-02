from __future__ import annotations

import html
import json
import re
from typing import Any

import requests
from bs4 import BeautifulSoup
from playwright.sync_api import sync_playwright

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    )
}


def html_to_text(raw_html: str | None) -> str | None:
    if not raw_html:
        return None
    # Unescape first because JSON-LD often HTML-encodes tags (&lt;p&gt;)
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

            # Extract location safely (can be dict, list of dicts, or omitted)
            loc = node.get("jobLocation")
            if isinstance(loc, list) and loc:
                loc = loc[0]
            addr = loc.get("address") if isinstance(loc, dict) else None
            if isinstance(addr, dict):
                location = ", ".join(
                    filter(
                        None,
                        [
                            addr.get("addressLocality"),
                            addr.get("addressRegion"),
                            addr.get("addressCountry"),
                        ],
                    )
                )
            else:
                location = addr if isinstance(addr, str) else None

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


def parse_visible_text(page_html: str, url: str) -> dict[str, Any]:
    soup = BeautifulSoup(page_html, "html.parser")
    for junk in soup(["script", "style", "noscript", "nav", "header", "footer"]):
        junk.decompose()

    h1 = soup.find("h1")
    title = h1.get_text(" ", strip=True) if h1 else (soup.title.string.strip() if soup.title else None)
    main = soup.find("main") or soup.find("article") or soup.body
    body_text = main.get_text("\n", strip=True) if main else ""
    body_text = re.sub(r"\n{3,}", "\n\n", body_text)

    return {
        "method": "playwright_dom",
        "url": url,
        "title": title,
        "req_id": None,
        "location": None,
        "workplace_type": None,
        "employment_type": None,
        "posted_date": None,
        "description": body_text,
    }


def extract_direct(url: str, timeout: int = 12) -> dict[str, Any] | None:
    try:
        resp = requests.get(url, headers=HEADERS, timeout=timeout)
        if not resp.ok:
            return None
        return parse_json_ld(resp.text, url, method="direct_http")
    except requests.RequestException:
        return None


def extract_playwright(url: str, timeout_ms: int = 15000) -> dict[str, Any]:
    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        page = browser.new_page()
        page.goto(url, wait_until="domcontentloaded", timeout=timeout_ms)

        # Wait specifically until a JobPosting JSON-LD block is injected by the SPA
        try:
            page.wait_for_function(
                """() => Array.from(document.querySelectorAll('script[type="application/ld+json"]'))
                    .some(s => (s.textContent || '').includes('JobPosting'))""",
                timeout=8000,
            )
        except Exception:
            # No JSON-LD appeared; give visible content a moment to finish rendering
            page.wait_for_timeout(2000)

        rendered_html = page.content()
        browser.close()

    return parse_json_ld(rendered_html, url, method="playwright_jsonld") or parse_visible_text(
        rendered_html, url
    )


def extract_job(url: str) -> dict[str, Any]:
    return extract_direct(url) or extract_playwright(url)