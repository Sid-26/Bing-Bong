from __future__ import annotations

import json
import logging
from typing import Any, Callable

from filters import _build_word_regex
from http_client import StealthClient
from utils import format_posted_date

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)  # Lambda's root logger is WARNING, which would drop the token counts

# The model scores resume fit only. Location and work mode are facts it reports, and this
# module scores them from the profile's ranked preferences, so that ordering is exact.
GEMINI_URL = "https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
DEFAULT_MODEL = "gemini-3.8-flash"
MAX_DESCRIPTION_CHARS = 15_000
GEMINI_TIMEOUT_SECONDS = 90
GEMINI_MAX_OUTPUT_TOKENS = 8192  # includes thinking tokens

RESUME_DIMENSIONS = ("skills", "experience", "role", "education")
PREFERENCE_DIMENSIONS = ("location", "work_mode", "yoe")
WORK_MODES = ("remote", "hybrid", "onsite", "unknown")
SENIORITIES = ("intern", "junior", "intermediate", "senior", "lead", "unknown")

# Used only for settings a profile's config leaves out; the config is where these are tuned
DEFAULT_WEIGHTS = {
    "skills": 30, "experience": 20, "role": 15, "education": 5, "location": 15, "work_mode": 15,
    "yoe": 0,  # years of experience counts only once a profile's weights give it a weight
}
DEFAULT_WORK_MODE_SCORES = {
    "remote": 100, "hybrid_max": 90, "hybrid_day_penalty": 5, "hybrid_unknown_days": 80,
    "onsite": 50, "unknown": 60,
}
DEFAULT_OTHER_LOCATION_SCORE = 30
# Years of experience a posting asks for -> score. More years than the highest one listed get
# more_score, and a posting that states no years counts as unknown_years.
DEFAULT_YOE = {"scores": {"0": 100, "1": 100, "2": 80, "3": 45}, "more_score": 10, "unknown_years": 0}
MAX_YEARS = 40
DEFAULT_THRESHOLD = 70
DEFAULT_MAX_PER_DAY = 100

# (lowest total, label, Discord embed colour)
LABEL_BANDS = (
    (85, "EXCELLENT MATCH", 0x1F8B4C),
    (70, "GOOD MATCH", 0x57F287),
    (55, "FAIR MATCH", 0xFEE75C),
    (0, "WEAK MATCH", 0xED4245),
)

RUBRIC = """You are an experienced technical recruiter. Score how well each of a candidate's resumes fits one job posting.

Score every resume independently on four dimensions, each an integer from 0 to 100:
- skills: the share of the posting's required skills, tools and technologies that the resume names or clearly demonstrates. A related one (another database, cloud or scripting language) earns at most half credit, and preferred or asset skills never lift the score above what the required ones earn. 90+ every required skill; 70 about three quarters; 50 about half; 35 about a third; 15 few or none.
- experience: the candidate's professional experience against what the posting asks, counting co-ops and internships for their real length. Stay in the lower half unless the resume clearly meets the asked years in the same kind of work. 80+ clearly meets it; 60 about a year short, or a different domain; 40 clearly short or clearly overqualified; 20 far off (for example a senior role for a new graduate).
- role: how close the resume's past work and projects are to this role's day-to-day work and domain. 90+ the same kind of role; 70 closely related; 50 loosely related; 20 unrelated.
- education: degrees, fields and certifications against the posting's requirements. 90+ meets or exceeds; 70 mostly meets; 50 partly; 20 misses a stated hard requirement. When the posting states no education requirement, score 80.

Rules:
- Grade strictly. When the evidence is partial or only adjacent, give the lower score.
- Credit only what a resume shows. Never assume a skill that is not written.
- Penalize a seniority mismatch in experience.
- Use the candidate notes, when given, only to judge role fit.
- strengths and gaps: at most 3 each, each 12 words or fewer, specific to this posting.

Also report facts about the posting itself. Do not score them:
- work_mode: "remote", "hybrid" or "onsite" only when the posting says so, otherwise "unknown". Remote within a country is "remote".
- office_days_per_week: the in-office days per week a hybrid posting states (0 to 5), otherwise null.
- locations: the cities or regions this role can actually be based in, as written. A sentence in the description saying where the position can be located is authoritative: report only those places, even when the Location line, a location list or a header names more. Otherwise report the places the posting gives, preferring cities over a bare province or country. Empty when none are stated.
- seniority: intern, junior, intermediate, senior, lead or unknown.
- years_experience_min: the fewest years of professional experience the posting explicitly asks for, as an integer. For a range take the lower number ("3-5 years" is 3). When several different amounts are written, give the largest. Count only years that are written: never infer them from the title, seniority words or the duties. null when the posting states no years.
- salary: the pay range as written, or null.
- tags: up to 5 short keywords for the role's main technologies or focus.

Answer with JSON only, matching the schema."""


class ScoringError(Exception):
    """The model's answer could not be used. Only this posting fails."""


class ScorerUnavailable(Exception):
    """The API or its key cannot be used right now. The whole run stops and tries again later."""


def response_schema(resume_ids: list[str]) -> dict[str, Any]:
    score = {"type": "integer", "minimum": 0, "maximum": 100}
    short_list = {"type": "array", "items": {"type": "string"}, "maxItems": 3}
    return {
        "type": "object",
        "properties": {
            "posting": {
                "type": "object",
                "properties": {
                    "work_mode": {"type": "string", "enum": list(WORK_MODES)},
                    "office_days_per_week": {"type": ["integer", "null"], "minimum": 0, "maximum": 5},
                    "locations": {"type": "array", "items": {"type": "string"}, "maxItems": 10},
                    "seniority": {"type": "string", "enum": list(SENIORITIES)},
                    "years_experience_min": {"type": ["integer", "null"], "minimum": 0, "maximum": MAX_YEARS},
                    "salary": {"type": ["string", "null"]},
                    "tags": {"type": "array", "items": {"type": "string"}, "maxItems": 5},
                },
                "required": [
                    "work_mode", "office_days_per_week", "locations", "seniority",
                    "years_experience_min", "salary", "tags",
                ],
            },
            "resumes": {
                "type": "array",
                "items": {
                    "type": "object",
                    "properties": {
                        "id": {"type": "string", "enum": list(resume_ids)},
                        **{dim: score for dim in RESUME_DIMENSIONS},
                        "strengths": short_list,
                        "gaps": short_list,
                    },
                    "required": ["id", *RESUME_DIMENSIONS, "strengths", "gaps"],
                },
            },
        },
        "required": ["posting", "resumes"],
    }


def build_prompt(settings: dict[str, Any], posting: dict[str, Any]) -> str:
    """The user turn. What stays the same for a profile (notes, resumes) comes first and the
    posting last, so Gemini's implicit caching can reuse the repeated beginning."""
    notes = ((settings.get("preferences") or {}).get("notes") or "").strip() or "(none)"
    resumes = "\n\n".join(
        f"=== RESUME id: {rid} ===\n{text}" for rid, text in (settings.get("resumes") or {}).items()
    )
    description = (posting.get("description") or "")[:MAX_DESCRIPTION_CHARS]
    return (
        f"CANDIDATE NOTES:\n{notes}\n\n"
        f"RESUMES:\n{resumes}\n\n"
        "JOB POSTING:\n"
        f"Company: {posting.get('company') or 'Unknown'}\n"
        f"Title: {posting.get('title') or 'Unknown'}\n"
        f"Location: {posting.get('location') or 'Not stated'}\n"
        f"Workplace type: {posting.get('workplace_type') or 'Not stated'}\n"
        f"Description:\n{description}"
    )


def call_gemini(
    api_key: str,
    model: str,
    prompt: str,
    schema: dict[str, Any],
    client: StealthClient,
) -> tuple[Any, dict[str, Any]]:
    """One generateContent call. Returns (parsed JSON answer, usageMetadata)."""
    body = {
        "systemInstruction": {"parts": [{"text": RUBRIC}]},
        "contents": [{"role": "user", "parts": [{"text": prompt}]}],
        "generationConfig": {
            "responseMimeType": "application/json",
            "responseJsonSchema": schema,
            "thinkingConfig": {"thinkingLevel": "LOW"},
            "maxOutputTokens": GEMINI_MAX_OUTPUT_TOKENS,
        },
    }
    try:
        resp = client.request_with_backoff(
            "POST",
            GEMINI_URL.format(model=model),
            json=body,
            headers={"x-goog-api-key": api_key, "Content-Type": "application/json"},
            timeout=GEMINI_TIMEOUT_SECONDS,
        )
    except Exception as exc:
        raise ScorerUnavailable(f"Gemini request failed: {exc}") from exc
    if resp.status_code == 400 and "API_KEY" not in resp.text:
        # Something about this request (Gemini also answers 400 for a bad key, handled below)
        raise ScoringError(f"Gemini rejected the request: {resp.text[:300]}")
    if resp.status_code != 200:
        raise ScorerUnavailable(f"Gemini returned HTTP {resp.status_code}: {resp.text[:300]}")

    data = resp.json()
    usage = data.get("usageMetadata") or {}
    candidate = (data.get("candidates") or [{}])[0]
    parts = (candidate.get("content") or {}).get("parts") or []
    text = "".join(p.get("text", "") for p in parts if not p.get("thought"))
    if not text.strip():
        raise ScoringError(f"Empty answer (finishReason {candidate.get('finishReason')})")
    try:
        return json.loads(text), usage
    except json.JSONDecodeError as exc:
        raise ScoringError(f"The answer is not JSON: {exc}") from exc


def _score_value(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ScoringError(f"A score is missing or not a number: {value!r}")
    return max(0, min(100, round(value)))


def _short_list(value: Any, limit: int) -> list[str]:
    items = value if isinstance(value, list) else []
    return [str(v).strip() for v in items if str(v).strip()][:limit]


def validate(raw: Any, resume_ids: list[str]) -> dict[str, Any]:
    """Check the model's answer and normalize it. Raises ScoringError when it cannot be used."""
    if not isinstance(raw, dict):
        raise ScoringError("The answer is not a JSON object")
    posting = raw.get("posting") if isinstance(raw.get("posting"), dict) else {}

    work_mode = str(posting.get("work_mode") or "unknown").strip().lower()
    if work_mode not in WORK_MODES:
        work_mode = "unknown"
    days = posting.get("office_days_per_week")
    if isinstance(days, bool) or not isinstance(days, int) or not 0 <= days <= 5:
        days = None
    seniority = str(posting.get("seniority") or "unknown").strip().lower()
    if seniority not in SENIORITIES:
        seniority = "unknown"
    years = posting.get("years_experience_min")
    if isinstance(years, float) and years.is_integer():
        years = int(years)
    if isinstance(years, bool) or not isinstance(years, int) or not 0 <= years <= MAX_YEARS:
        years = None
    salary = str(posting.get("salary") or "").strip() or None

    resumes: dict[str, dict[str, Any]] = {}
    for entry in raw.get("resumes") or []:
        if not isinstance(entry, dict) or entry.get("id") not in resume_ids or entry["id"] in resumes:
            continue
        resumes[entry["id"]] = {
            **{dim: _score_value(entry.get(dim)) for dim in RESUME_DIMENSIONS},
            "strengths": _short_list(entry.get("strengths"), 3),
            "gaps": _short_list(entry.get("gaps"), 3),
        }
    missing = [rid for rid in resume_ids if rid not in resumes]
    if missing:
        raise ScoringError(f"No scores for resume(s) {missing}")

    return {
        "posting": {
            "work_mode": work_mode,
            "office_days_per_week": days,
            "locations": _short_list(posting.get("locations"), 10),
            "seniority": seniority,
            "years_experience_min": years,
            "salary": salary,
            "tags": _short_list(posting.get("tags"), 5),
        },
        "resumes": resumes,
    }


def location_score(
    preferences: dict[str, Any], work_mode: str, locations: list[str]
) -> tuple[int, str | None]:
    """
    (score, the place that earned it, as the posting wrote it) from the ranked
    preferences.locations list. A remote posting takes the entry that lists "remote".
    Otherwise each place the posting names is matched as whole words and the best-scoring
    entry wins, so a posting open in several cities gets its best one. The longest words
    are matched first and claim their text, so "Greater Toronto Area" counts as the GTA
    entry and not as Toronto. Nothing matched gives other_location_score.
    """
    ranked = [e for e in preferences.get("locations") or [] if isinstance(e, dict)]
    if work_mode == "remote":
        for entry in ranked:
            if "remote" in {str(m).strip().lower() for m in entry.get("match") or []}:
                return int(entry.get("score", 0)), "Remote"

    # (word, its entry's score), longest word first
    words = sorted(
        (
            (str(word).strip(), int(entry.get("score", 0)))
            for entry in ranked
            for word in entry.get("match") or []
            if str(word).strip()
        ),
        key=lambda pair: len(pair[0]),
        reverse=True,
    )
    best: tuple[int, str] | None = None
    for place in locations:
        if not place:
            continue
        claimed: list[tuple[int, int]] = []
        for word, score in words:
            pattern = _build_word_regex([word])
            for m in pattern.finditer(place) if pattern else ():
                if any(m.start() < end and start < m.end() for start, end in claimed):
                    continue
                claimed.append((m.start(), m.end()))
                if best is None or score > best[0]:
                    best = (score, place)
    if best:
        return best
    return int(preferences.get("other_location_score", DEFAULT_OTHER_LOCATION_SCORE)), None


def work_mode_score(preferences: dict[str, Any], work_mode: str, office_days: int | None) -> int:
    """Remote, hybrid and onsite from preferences.work_mode. Hybrid loses hybrid_day_penalty
    for each office day after the first, never dropping below onsite."""
    scores = {**DEFAULT_WORK_MODE_SCORES, **(preferences.get("work_mode") or {})}
    if work_mode == "remote":
        return int(scores["remote"])
    if work_mode == "onsite":
        return int(scores["onsite"])
    if work_mode == "hybrid":
        if office_days is None:
            return int(scores["hybrid_unknown_days"])
        reduced = scores["hybrid_max"] - scores["hybrid_day_penalty"] * (max(1, office_days) - 1)
        return int(max(scores["onsite"], reduced))
    return int(scores["unknown"])


def _optional_int(value: Any) -> int | None:
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _int(value: Any, default: int) -> int:
    number = _optional_int(value)
    return default if number is None else number


def _yoe_settings(preferences: dict[str, Any]) -> dict[str, Any]:
    return {**DEFAULT_YOE, **(preferences.get("yoe") or {})}


def _effective_years(settings: dict[str, Any], years: int | None) -> int:
    """The years used for scoring: those the posting states, else unknown_years (0 by default)."""
    if years is not None:
        return years
    return max(0, _int(settings.get("unknown_years"), 0))


def yoe_score(preferences: dict[str, Any], years: int | None) -> int:
    """
    Score the years of experience a posting asks for from preferences.yoe.scores
    ({"0": 100, "1": 100, ...}). The entry for the largest listed year at or below the
    posting's years applies, and more years than the highest listed get more_score.
    """
    settings = _yoe_settings(preferences)
    wanted = _effective_years(settings, years)
    table: dict[int, int] = {}
    for key, value in (settings.get("scores") or {}).items():
        try:
            table[int(key)] = int(value)
        except (TypeError, ValueError):
            continue
    more = _int(settings.get("more_score"), DEFAULT_YOE["more_score"])
    if not table or wanted > max(table):
        return more
    eligible = [year for year in table if year <= wanted]
    return table[max(eligible)] if eligible else table[min(table)]


def yoe_cap(preferences: dict[str, Any], years: int | None) -> int | None:
    """
    The highest total allowed for a posting asking this many years, from
    preferences.yoe.cap ({"min_years": 4, "max_total": 60}), or None when no cap applies.
    """
    settings = _yoe_settings(preferences)
    cap = settings.get("cap")
    if not isinstance(cap, dict):
        return None
    try:
        min_years, max_total = int(cap["min_years"]), int(cap["max_total"])
    except (KeyError, TypeError, ValueError):
        return None
    return max_total if _effective_years(settings, years) >= min_years else None


def weighted_total(weights: dict[str, Any], sub: dict[str, int]) -> int:
    """Weighted average of the sub-scores, 0 to 100. Weights are relative, so they need not sum to 100."""
    used = {dim: max(0.0, float(weights.get(dim, 0))) for dim in sub}
    total_weight = sum(used.values())
    if total_weight <= 0:
        used = {dim: float(DEFAULT_WEIGHTS.get(dim, 0)) for dim in sub}
        total_weight = sum(used.values())
    return round(sum(used[dim] * sub[dim] for dim in sub) / total_weight)


def label_for(total: int) -> tuple[str, int]:
    for lowest, label, colour in LABEL_BANDS:
        if total >= lowest:
            return label, colour
    return LABEL_BANDS[-1][1], LABEL_BANDS[-1][2]


def score_posting(
    settings: dict[str, Any],
    posting: dict[str, Any],
    api_key: str,
    client: StealthClient,
    model: str | None = None,
    on_call: Callable[[], None] | None = None,
) -> dict[str, Any]:
    """
    Score one posting for one profile: one Gemini call covering all of the profile's
    resumes (retried once if the answer is unusable), then the preference scores and the
    weighted total for each resume. The best resume's result is returned. on_call runs
    before every Gemini request (the daily cap counts requests).
    """
    resume_ids = list(settings.get("resumes") or {})
    if not resume_ids:
        raise ScoringError("The profile has no resumes")
    model = model or settings.get("model") or DEFAULT_MODEL
    prompt = build_prompt(settings, posting)
    schema = response_schema(resume_ids)

    answer: dict[str, Any] | None = None
    for attempt in (1, 2):
        if on_call:
            on_call()
        raw, usage = call_gemini(api_key, model, prompt, schema, client)
        logger.info(
            "Gemini %s tokens: prompt=%s cached=%s output=%s thinking=%s",
            model,
            usage.get("promptTokenCount"),
            usage.get("cachedContentTokenCount", 0),
            usage.get("candidatesTokenCount"),
            usage.get("thoughtsTokenCount", 0),
        )
        try:
            answer = validate(raw, resume_ids)
            break
        except ScoringError as exc:
            if attempt == 2:
                raise
            logger.warning("Unusable answer from %s (%s); asking once more", model, exc)
    assert answer is not None

    facts = answer["posting"]
    preferences = settings.get("preferences") or {}
    # The model has read the description, so its places win. The scraped location field can list
    # offices the text rules out, and is used only when the model found none.
    places = facts["locations"] or [posting.get("location") or ""]
    loc_score, loc_match = location_score(preferences, facts["work_mode"], places)
    mode_score = work_mode_score(preferences, facts["work_mode"], facts["office_days_per_week"])
    years = facts["years_experience_min"]
    years_score = yoe_score(preferences, years)
    cap = yoe_cap(preferences, years)
    weights = {**DEFAULT_WEIGHTS, **(settings.get("weights") or {})}
    # How far location, work mode and years may lift a total above the resume fit; None: no limit
    boost = _optional_int(settings.get("max_preference_boost"))

    best: dict[str, Any] | None = None
    for rid, scores in answer["resumes"].items():
        sub = {
            **{dim: scores[dim] for dim in RESUME_DIMENSIONS},
            "location": loc_score,
            "work_mode": mode_score,
            "yoe": years_score,
        }
        total = weighted_total(weights, sub)
        fit = weighted_total(weights, {dim: scores[dim] for dim in RESUME_DIMENSIONS})
        fit_capped = boost is not None and total > fit + boost
        if fit_capped:
            total = fit + boost
        capped = cap is not None and total > cap
        if capped:
            total = cap
        if best is None or total > best["total"]:
            best = {
                "total": total,
                "resume": rid,
                "sub": sub,
                "resume_fit": fit,
                "fit_capped": fit_capped,
                "yoe_capped": capped,
                "strengths": scores["strengths"],
                "gaps": scores["gaps"],
            }
    assert best is not None

    return {
        **best,
        "label": label_for(best["total"])[0],
        "model": model,
        "work_mode": facts["work_mode"],
        "office_days_per_week": facts["office_days_per_week"],
        "location_match": loc_match,
        "locations": facts["locations"],
        "seniority": facts["seniority"],
        "years_experience_min": years,
        "salary": facts["salary"],
        "tags": facts["tags"],
    }


def _work_mode_text(result: dict[str, Any]) -> str:
    mode = result.get("work_mode") or "unknown"
    if mode == "hybrid" and result.get("office_days_per_week") is not None:
        days = result["office_days_per_week"]
        return f"Hybrid · {days} day{'s' if days != 1 else ''} in office"
    return {"remote": "Remote", "hybrid": "Hybrid", "onsite": "Onsite"}.get(mode, "Not stated")


def build_score_embed(item: dict[str, Any], result: dict[str, Any], profile_name: str) -> dict[str, Any]:
    """The scored alert: score and label first, then where and how the job is done, then why."""
    label, colour = label_for(result["total"])
    sub = result.get("sub") or {}
    description = f"**{result['total']}% · {label}** · best resume: {result.get('resume')}"
    if result.get("tags"):
        description += "\n" + " · ".join(result["tags"])

    place = result.get("location_match") or ", ".join(result.get("locations") or []) or item.get("location")
    fields = [
        {"name": "Location", "value": (place or "Not stated")[:250], "inline": True},
        {"name": "Work mode", "value": _work_mode_text(result), "inline": True},
    ]
    if result.get("salary"):
        fields.append({"name": "Salary", "value": str(result["salary"])[:250], "inline": True})
    if result.get("seniority") and result["seniority"] != "unknown":
        fields.append({"name": "Seniority", "value": result["seniority"].title(), "inline": True})
    years = result.get("years_experience_min")
    if years is not None:
        fields.append({"name": "Experience asked", "value": f"{years} year{'s' if years != 1 else ''}", "inline": True})
    posted = format_posted_date(item.get("posted_date"))
    if posted:
        fields.append({"name": "Posted", "value": posted, "inline": True})
    if result.get("strengths"):
        fields.append({"name": "Strengths", "value": "\n".join(f"• {s}" for s in result["strengths"])[:1000]})
    if result.get("gaps"):
        fields.append({"name": "Gaps", "value": "\n".join(f"• {g}" for g in result["gaps"][:2])[:1000]})
    parts = [
        f"Skills {sub.get('skills')}",
        f"Exp {sub.get('experience')}",
        f"Role {sub.get('role')}",
        f"Edu {sub.get('education')}",
        f"Location {sub.get('location')}",
        f"Mode {sub.get('work_mode')}",
    ]
    if "yoe" in sub:  # scores saved before years of experience existed have none
        parts.append(f"YOE {sub['yoe']}")
    scores_text = " · ".join(parts)
    if result.get("fit_capped"):
        scores_text += f"\nTotal capped: resume fit is only {result.get('resume_fit')}"
    if result.get("yoe_capped"):
        scores_text += "\nTotal capped: the posting asks for more years than you target"
    fields.append({"name": "Scores", "value": scores_text})

    return {
        "title": f"{item.get('company')} - {item.get('title')}"[:250],
        "url": item.get("url"),
        "color": colour,
        "description": description[:2000],
        "fields": fields,
        "footer": {"text": f"Profile: {profile_name} · {result.get('model')}"[:200]},
    }
