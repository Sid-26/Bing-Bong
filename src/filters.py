from __future__ import annotations

import re

AMBIGUOUS_LOCATION_RE = re.compile(
    r"^\d+\s+locations?$|^multiple\s+locations?$|^various\s+locations?$",
    re.IGNORECASE,
)
ONTARIO_ABBR_RE = re.compile(r"(?:^|[,\s(-])ON(?=$|[,\s)-])")


def _build_word_regex(keywords: list[str] | None) -> re.Pattern[str] | None:
    cleaned = [k.strip() for k in (keywords or []) if k and k.strip()]
    if not cleaned:
        return None
    cleaned.sort(key=len, reverse=True)
    pattern = "|".join(re.escape(k) for k in cleaned)
    return re.compile(rf"(?<!\w)(?:{pattern})(?!\w)", re.IGNORECASE)


def matches_title(
    title: str | None,
    title_keywords: list[str] | None,
    seniority_flags: list[str] | None = None,
) -> bool:
    """Return True if title matches at least one keyword and zero seniority flags."""
    if not title or not title.strip():
        return False

    include_re = _build_word_regex(title_keywords)
    if include_re and not include_re.search(title):
        return False

    exclude_re = _build_word_regex(seniority_flags)
    if exclude_re and exclude_re.search(title):
        return False

    return True


def matches_location(
    location: str | None,
    workplace_type: str | None,
    location_keywords: list[str] | None,
    allow_missing: bool = False,
) -> bool:
    """
    Check location and workplace_type against location_keywords.
    Use allow_missing=True during Stage 1 discovery so ambiguous values
    like Workday's "2 Locations" pass through to Stage 2 extraction.
    """
    if not location_keywords:
        return True

    raw_loc = (location or "").strip()
    raw_workplace = (workplace_type or "").strip()

    if not raw_loc and not raw_workplace:
        return allow_missing

    if raw_loc and AMBIGUOUS_LOCATION_RE.match(raw_loc) and not raw_workplace:
        return allow_missing

    normalized_parts = [raw_loc, raw_workplace]
    if "telecommute" in raw_workplace.lower():
        normalized_parts.append("remote")
    combined = " | ".join(p for p in normalized_parts if p)

    loc_re = _build_word_regex(location_keywords)
    if loc_re and loc_re.search(combined):
        return True

    lower_kws = {k.strip().lower() for k in location_keywords}
    if "ontario" in lower_kws and ONTARIO_ABBR_RE.search(raw_loc):
        return True

    return False


def find_keyword_hits(text: str, keywords: list[str] | None) -> list[str]:
    """Return all description keywords matching on word boundaries."""
    if not keywords:
        return []
    hits: list[str] = []
    for kw in keywords:
        pat = _build_word_regex([kw])
        if pat and pat.search(text):
            hits.append(kw)
    return hits