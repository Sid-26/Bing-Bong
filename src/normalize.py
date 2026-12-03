import re
from typing import Any
from playwright.sync_api import sync_playwright
from extract import extract_job

# Assume extract_job(url) from the two-path extractor is imported here


def collect_matching_job_urls(
    board_url: str,
    title_keywords: list[str],
    exclude_keywords: list[str] | None = None,
    timeout_ms: int = 15000,
) -> list[str]:
    """Filter relevant job links directly on the listings page before opening them."""
    include_re = re.compile("|".join(map(re.escape, title_keywords)), re.IGNORECASE)
    exclude_re = (
        re.compile("|".join(map(re.escape, exclude_keywords)), re.IGNORECASE)
        if exclude_keywords
        else None
    )

    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True, args=LAMBDA_CHROMIUM_ARGS)
        page = browser.new_page()
        page.goto(board_url, wait_until="domcontentloaded", timeout=timeout_ms)
        page.wait_for_timeout(3000)  # Let SPA job list render

        # Extract all anchor hrefs + visible text in one browser round-trip
        links: list[dict[str, str]] = page.evaluate(
            """() => Array.from(document.querySelectorAll('a[href]')).map(a => ({
                href: a.href,
                text: (a.innerText || a.getAttribute('aria-label') || '').trim()
            }))"""
        )
        browser.close()

    matched_urls: list[str] = []
    seen: set[str] = set()

    for link in links:
        href, text = link["href"], link["text"]
        if not text or href in seen or not href.startswith("http"):
            continue
        if not include_re.search(text):
            continue
        if exclude_re and exclude_re.search(text):
            continue

        seen.add(href)
        matched_urls.append(href)

    return matched_urls


def scrape_relevant_jobs(
    board_url: str,
    title_keywords: list[str],
    desc_keywords: list[str] | None = None,
    exclude_keywords: list[str] | None = None,
) -> list[dict[str, Any]]:
    # 1. Pre-filter on the listings page (avoids opening irrelevant jobs)
    urls = collect_matching_job_urls(board_url, title_keywords, exclude_keywords)

    desc_re = (
        re.compile("|".join(map(re.escape, desc_keywords)), re.IGNORECASE)
        if desc_keywords
        else None
    )

    # 2. Extract only matching URLs and apply optional description-level filter
    results: list[dict[str, Any]] = []
    for url in urls:
        job = extract_job(url)
        text_blob = f"{job.get('title') or ''}\n{job.get('description') or ''}"

        if desc_re and not desc_re.search(text_blob):
            continue  # Discard immediately if description doesn't match

        results.append(job)

    return results