import json
from types import SimpleNamespace

import boto3
import pytest
from moto import mock_aws

import handlers
import scoring
from db import DynamoJobStore
from scoring import (
    ScorerUnavailable,
    ScoringError,
    build_prompt,
    build_score_embed,
    call_gemini,
    label_for,
    location_score,
    response_schema,
    score_posting,
    validate,
    weighted_total,
    work_mode_score,
    yoe_cap,
    yoe_score,
)
from utils import canonicalize_url, hash_url

CONFIG_BUCKET = "config-test"
POSTINGS_BUCKET = "postings-test"
JOB_URL = "https://boards.greenhouse.io/acme/jobs/101"
URL_HASH = hash_url(canonicalize_url(JOB_URL))
SCORING_WEBHOOK = "https://discord.test/webhook/scored"

# The ranking from the plan: remote, Toronto, GTA, Montreal, Vancouver
PREFERENCES = {
    "locations": [
        {"match": ["remote"], "score": 100},
        {"match": ["toronto"], "score": 90},
        {"match": ["gta", "greater toronto area", "mississauga", "markham"], "score": 80},
        {"match": ["montreal", "montréal"], "score": 65},
        {"match": ["vancouver"], "score": 55},
    ],
    "other_location_score": 30,
    "work_mode": {
        "remote": 100, "hybrid_max": 90, "hybrid_day_penalty": 5, "hybrid_unknown_days": 80,
        "onsite": 50, "unknown": 60,
    },
    "notes": "New-grad roles.",
}


def _answer(work_mode="hybrid", days=2, locations=("Toronto, ON",), years=None, **resume_scores):
    """A model answer in the response schema's shape. resume_scores: id -> (skills, exp, role, edu)."""
    resume_scores = resume_scores or {"swe": (80, 70, 80, 90)}
    return {
        "posting": {
            "work_mode": work_mode,
            "office_days_per_week": days,
            "locations": list(locations),
            "seniority": "junior",
            "years_experience_min": years,
            "salary": "$80,000 - $95,000",
            "tags": ["python", "aws"],
        },
        "resumes": [
            {
                "id": rid,
                "skills": s[0], "experience": s[1], "role": s[2], "education": s[3],
                "strengths": ["Python services in production"],
                "gaps": ["No Kubernetes"],
            }
            for rid, s in resume_scores.items()
        ],
    }


# ---- deterministic scoring ----


def test_weighted_total_normalizes_the_weights():
    sub = {"skills": 100, "location": 50}
    assert weighted_total({"skills": 1, "location": 1}, sub) == 75
    assert weighted_total({"skills": 30, "location": 10}, sub) == 88  # 87.5 rounds up
    # All-zero weights fall back to the defaults instead of dividing by zero
    assert weighted_total({"skills": 0, "location": 0}, sub) == round((30 * 100 + 15 * 50) / 45)


@pytest.mark.parametrize(
    ("total", "label"),
    [(100, "EXCELLENT MATCH"), (85, "EXCELLENT MATCH"), (84, "GOOD MATCH"), (70, "GOOD MATCH"),
     (69, "FAIR MATCH"), (55, "FAIR MATCH"), (54, "WEAK MATCH"), (0, "WEAK MATCH")],
)
def test_label_bands(total, label):
    assert label_for(total)[0] == label


@pytest.mark.parametrize(
    ("work_mode", "locations", "expected"),
    [
        ("remote", ["Toronto, ON"], (100, "Remote")),
        ("onsite", ["Toronto, Ontario, Canada"], (90, "Toronto, Ontario, Canada")),
        ("onsite", ["Mississauga, ON"], (80, "Mississauga, ON")),
        ("onsite", ["Greater Toronto Area"], (80, "Greater Toronto Area")),  # not Toronto
        ("hybrid", ["Montréal, QC"], (65, "Montréal, QC")),
        ("hybrid", ["Montreal"], (65, "Montreal")),
        ("onsite", ["Vancouver, BC"], (55, "Vancouver, BC")),
        ("onsite", ["Calgary, AB"], (30, None)),
        ("onsite", [], (30, None)),
        # A posting open in several cities takes its best one
        ("hybrid", ["Vancouver, BC", "Montreal, QC", "Toronto, ON"], (90, "Toronto, ON")),
        ("hybrid", ["Toronto or Mississauga"], (90, "Toronto or Mississauga")),
    ],
)
def test_location_score_follows_the_ranked_preferences(work_mode, locations, expected):
    assert location_score(PREFERENCES, work_mode, locations) == expected


def test_location_score_without_a_remote_entry_matches_places_only():
    prefs = {"locations": [{"match": ["toronto"], "score": 90}], "other_location_score": 10}
    assert location_score(prefs, "remote", ["Toronto"]) == (90, "Toronto")
    assert location_score(prefs, "remote", []) == (10, None)


@pytest.mark.parametrize(
    ("work_mode", "days", "expected"),
    [
        ("remote", None, 100),
        ("hybrid", 0, 90),
        ("hybrid", 1, 90),
        ("hybrid", 2, 85),
        ("hybrid", 3, 80),
        ("hybrid", 4, 75),
        ("hybrid", None, 80),
        ("onsite", None, 50),
        ("unknown", None, 60),
    ],
)
def test_work_mode_score_prefers_remote_then_fewer_office_days(work_mode, days, expected):
    assert work_mode_score(PREFERENCES, work_mode, days) == expected


def test_hybrid_never_scores_below_onsite():
    prefs = {"work_mode": {"hybrid_max": 90, "hybrid_day_penalty": 30, "onsite": 50}}
    assert work_mode_score(prefs, "hybrid", 4) == 50


def test_work_mode_score_defaults_when_the_config_has_none():
    assert work_mode_score({}, "hybrid", 3) == 80
    assert work_mode_score({}, "onsite", None) == 50


@pytest.mark.parametrize(
    ("years", "expected"),
    [(0, 100), (1, 100), (2, 80), (3, 45), (4, 10), (9, 10), (None, 100)],  # none stated counts as 0
)
def test_yoe_score_default_table(years, expected):
    assert yoe_score(PREFERENCES, years) == expected


@pytest.mark.parametrize(
    ("yoe", "years", "expected"),
    [
        ({"scores": {"0": 100, "2": 80}}, 1, 100),  # between entries: the one below
        ({"scores": {"2": 80, "3": 40}}, 0, 80),  # fewer years than the lowest entry: the lowest
        ({"scores": {"0": 100}, "more_score": 5}, 1, 5),  # past the highest entry: more_score
        ({"scores": {}, "more_score": 7}, 0, 7),
        ({"scores": {"x": 1, "0": 90}}, 0, 90),  # unreadable entries are skipped
        ({"unknown_years": 3}, None, 45),  # no years stated counts as unknown_years
    ],
)
def test_yoe_score_uses_the_configured_table(yoe, years, expected):
    assert yoe_score({"yoe": yoe}, years) == expected


CAP = {"cap": {"min_years": 4, "max_total": 60}}


@pytest.mark.parametrize(
    ("yoe", "years", "expected"),
    [
        ({}, 9, None),  # no cap configured
        (CAP, 3, None),
        (CAP, 4, 60),
        (CAP, 9, 60),
        (CAP, None, None),  # none stated counts as 0 years
        ({**CAP, "unknown_years": 5}, None, 60),
        ({"cap": {"min_years": "x", "max_total": 60}}, 9, None),  # an unreadable cap is ignored
        ({"cap": "60"}, 9, None),
    ],
)
def test_yoe_cap(yoe, years, expected):
    assert yoe_cap({"yoe": yoe}, years) == expected


# ---- validating the model's answer ----


def test_validate_clamps_scores_and_normalizes_the_facts():
    raw = _answer(work_mode="Flexible", days=9, swe=(150, -5, 70.4, 80))
    raw["posting"]["seniority"] = "Principal"
    raw["posting"]["salary"] = "  "
    raw["resumes"].append({**raw["resumes"][0], "id": "not-a-resume"})

    out = validate(raw, ["swe"])

    assert out["resumes"] == {
        "swe": {"skills": 100, "experience": 0, "role": 70, "education": 80,
                "strengths": ["Python services in production"], "gaps": ["No Kubernetes"]},
    }
    assert out["posting"]["work_mode"] == "unknown"
    assert out["posting"]["office_days_per_week"] is None
    assert out["posting"]["seniority"] == "unknown"
    assert out["posting"]["salary"] is None


@pytest.mark.parametrize(
    ("raw", "resume_ids"),
    [
        (["not", "an", "object"], ["swe"]),
        (_answer(), ["swe", "data"]),  # no scores for "data"
        ({**_answer(), "resumes": [{**_answer()["resumes"][0], "skills": True}]}, ["swe"]),
        ({**_answer(), "resumes": [{**_answer()["resumes"][0], "skills": None}]}, ["swe"]),
        ({**_answer(), "resumes": "swe"}, ["swe"]),
    ],
)
def test_validate_rejects_unusable_answers(raw, resume_ids):
    with pytest.raises(ScoringError):
        validate(raw, resume_ids)


def test_validate_trims_long_lists():
    raw = _answer()
    raw["resumes"][0]["strengths"] = ["a", "b", "c", "d", " "]
    raw["posting"]["tags"] = list("abcdefg")
    out = validate(raw, ["swe"])
    assert out["resumes"]["swe"]["strengths"] == ["a", "b", "c"]
    assert out["posting"]["tags"] == list("abcde")


@pytest.mark.parametrize(
    ("value", "expected"),
    [(0, 0), (3, 3), (3.0, 3), (2.5, None), (None, None), ("3", None), (True, None), (-1, None), (41, None)],
)
def test_validate_normalizes_the_years_asked(value, expected):
    raw = _answer()
    raw["posting"]["years_experience_min"] = value
    assert validate(raw, ["swe"])["posting"]["years_experience_min"] == expected


def test_validate_treats_missing_years_as_not_stated():
    raw = _answer()
    del raw["posting"]["years_experience_min"]
    assert validate(raw, ["swe"])["posting"]["years_experience_min"] is None


# ---- the Gemini request ----


SETTINGS = {
    "enabled": True,
    "model": "gemini-3.8-flash",
    "preferences": PREFERENCES,
    "resumes": {"swe": "SWE resume: Python, AWS.", "data": "Data resume: SQL, dbt."},
}
POSTING = {
    "company": "Acme",
    "title": "Software Engineer",
    "location": "Toronto, ON",
    "workplace_type": "Hybrid",
    "description": "Build Python services. " * 10,
}


def test_prompt_puts_what_repeats_before_the_posting():
    prompt = build_prompt(SETTINGS, POSTING)
    positions = [prompt.index(part) for part in (
        "New-grad roles.", "=== RESUME id: swe ===", "=== RESUME id: data ===", "Company: Acme",
        "Build Python services.",
    )]
    assert positions == sorted(positions)


def test_prompt_caps_the_description():
    prompt = build_prompt(SETTINGS, {**POSTING, "description": "x" * 20_000})
    assert prompt.count("x") == scoring.MAX_DESCRIPTION_CHARS


class FakeClient:
    """Stands in for StealthClient: records requests, answers with the queued responses."""

    def __init__(self, *responses):
        self.responses = list(responses)
        self.requests = []

    def request_with_backoff(self, method, url, **kwargs):
        self.requests.append((method, url, kwargs))
        return self.responses.pop(0)


def _gemini_response(payload, status=200, thought=True):
    parts = [{"text": "thinking...", "thought": True}] if thought else []
    text = payload if isinstance(payload, str) else json.dumps(payload)
    parts.append({"text": text})
    body = {"candidates": [{"content": {"parts": parts}, "finishReason": "STOP"}],
            "usageMetadata": {"promptTokenCount": 1200, "candidatesTokenCount": 300}}
    return SimpleNamespace(status_code=status, text=json.dumps(body), json=lambda: body)


def _error_response(status, text):
    return SimpleNamespace(status_code=status, text=text, json=lambda: {})


def test_call_gemini_sends_the_schema_and_key_and_skips_thought_parts():
    schema = response_schema(["swe"])
    client = FakeClient(_gemini_response(_answer()))

    raw, usage = call_gemini("test-key", "gemini-3.8-flash", "PROMPT", schema, client)

    assert raw == _answer()
    assert usage["promptTokenCount"] == 1200
    method, url, kwargs = client.requests[0]
    assert method == "POST"
    assert url.endswith("/models/gemini-3.8-flash:generateContent")
    assert kwargs["headers"]["x-goog-api-key"] == "test-key"
    assert "test-key" not in url
    body = kwargs["json"]
    assert body["systemInstruction"]["parts"][0]["text"] == scoring.RUBRIC
    assert body["contents"][0]["parts"][0]["text"] == "PROMPT"
    config = body["generationConfig"]
    assert config["responseMimeType"] == "application/json"
    assert config["responseJsonSchema"] == schema
    assert config["thinkingConfig"] == {"thinkingLevel": "LOW"}
    # Gemini 3.6+ ignores these, so they are not sent
    assert "temperature" not in config and "topP" not in config


def test_response_schema_lists_the_resume_ids():
    schema = response_schema(["swe", "data"])
    item = schema["properties"]["resumes"]["items"]
    assert item["properties"]["id"]["enum"] == ["swe", "data"]
    assert set(item["required"]) >= {"skills", "experience", "role", "education"}


def test_response_schema_asks_for_the_years():
    posting = response_schema(["swe"])["properties"]["posting"]
    assert posting["properties"]["years_experience_min"]["type"] == ["integer", "null"]
    assert "years_experience_min" in posting["required"]


@pytest.mark.parametrize(
    ("response", "error"),
    [
        (_error_response(429, "RESOURCE_EXHAUSTED"), ScorerUnavailable),
        (_error_response(500, "INTERNAL"), ScorerUnavailable),
        (_error_response(403, "PERMISSION_DENIED"), ScorerUnavailable),
        (_error_response(400, '{"reason": "API_KEY_INVALID"}'), ScorerUnavailable),
        (_error_response(400, "INVALID_ARGUMENT: request too large"), ScoringError),
        (_gemini_response("not json"), ScoringError),
        (_gemini_response("", thought=False), ScoringError),
    ],
)
def test_call_gemini_errors(response, error):
    with pytest.raises(error):
        call_gemini("k", "m", "p", {}, FakeClient(response))


def test_call_gemini_network_failure_stops_the_run():
    class Broken:
        def request_with_backoff(self, *a, **kw):
            raise TimeoutError("out of time")

    with pytest.raises(ScorerUnavailable):
        call_gemini("k", "m", "p", {}, Broken())


# ---- scoring one posting ----


def test_score_posting_picks_the_best_resume_and_adds_the_preferences():
    answer = _answer(work_mode="hybrid", days=2, swe=(90, 80, 90, 90), data=(40, 50, 30, 90))
    client = FakeClient(_gemini_response(answer))

    result = score_posting(SETTINGS, POSTING, "k", client)

    assert result["resume"] == "swe"
    assert result["sub"] == {"skills": 90, "experience": 80, "role": 90, "education": 90,
                             "location": 90, "work_mode": 85, "yoe": 100}
    # (30*90 + 20*80 + 15*90 + 5*90 + 15*90 + 15*85) / 100. The yoe weight defaults to 0.
    assert result["total"] == 87
    assert result["label"] == "EXCELLENT MATCH"
    assert result["location_match"] == "Toronto, ON"
    assert result["model"] == "gemini-3.8-flash"
    assert result["salary"] == "$80,000 - $95,000"


def test_score_posting_uses_the_configured_weights():
    settings = {**SETTINGS, "resumes": {"swe": "x"},
                "weights": {"skills": 1, "experience": 0, "role": 0, "education": 0,
                            "location": 0, "work_mode": 0}}
    client = FakeClient(_gemini_response(_answer(swe=(42, 100, 100, 100))))
    assert score_posting(settings, POSTING, "k", client)["total"] == 42


YEARS_ONLY = {"skills": 1, "experience": 0, "role": 0, "education": 0, "location": 0, "work_mode": 0, "yoe": 1}


@pytest.mark.parametrize(
    ("years", "yoe", "total"),
    [(None, 100, 100), (0, 100, 100), (2, 80, 90), (4, 10, 55), (9, 10, 55)],
)
def test_score_posting_counts_the_years_asked(years, yoe, total):
    settings = {**SETTINGS, "resumes": {"swe": "x"}, "weights": YEARS_ONLY}
    client = FakeClient(_gemini_response(_answer(years=years, swe=(100, 0, 0, 0))))

    result = score_posting(settings, POSTING, "k", client)

    assert result["sub"]["yoe"] == yoe
    assert result["total"] == total  # (skills 100 + yoe) / 2
    assert result["years_experience_min"] == years
    assert result["yoe_capped"] is False


def test_score_posting_caps_the_total_when_many_years_are_asked():
    prefs = {**PREFERENCES, "yoe": CAP}
    # Only skills count, so without the cap a posting would total exactly the skills score
    settings = {**SETTINGS, "resumes": {"swe": "x"}, "preferences": prefs, "weights": {**YEARS_ONLY, "yoe": 0}}

    def run(years, skills):
        client = FakeClient(_gemini_response(_answer(years=years, swe=(skills, 0, 0, 0))))
        return score_posting(settings, POSTING, "k", client)

    capped = run(5, 100)
    assert (capped["total"], capped["yoe_capped"], capped["label"]) == (60, True, "FAIR MATCH")
    assert capped["sub"]["skills"] == 100  # the sub-scores are not changed

    assert (run(3, 100)["total"], run(3, 100)["yoe_capped"]) == (100, False)
    assert (run(None, 100)["total"], run(None, 100)["yoe_capped"]) == (100, False)
    # A cap never raises a total
    assert (run(6, 20)["total"], run(6, 20)["yoe_capped"]) == (20, False)


def test_score_posting_takes_places_from_the_model_over_the_scraped_location():
    # The scraped field names Toronto, but the description only offers two other offices
    client = FakeClient(_gemini_response(_answer(locations=("Winnipeg", "London"), swe=(80, 80, 80, 80))))

    result = score_posting({**SETTINGS, "resumes": {"swe": "x"}}, POSTING, "k", client)

    assert result["sub"]["location"] == 30
    assert result["location_match"] is None
    assert result["locations"] == ["Winnipeg", "London"]


def test_score_posting_uses_the_scraped_location_when_the_model_found_none():
    client = FakeClient(_gemini_response(_answer(locations=(), swe=(80, 80, 80, 80))))

    result = score_posting({**SETTINGS, "resumes": {"swe": "x"}}, POSTING, "k", client)

    assert (result["sub"]["location"], result["location_match"]) == (90, "Toronto, ON")


BOOST_WEIGHTS = {"skills": 25, "experience": 10, "role": 15, "education": 5, "location": 15, "work_mode": 10, "yoe": 20}


def _score_with_boost(skills_etc, **settings):
    client = FakeClient(_gemini_response(_answer(days=None, swe=skills_etc)))
    base = {**SETTINGS, "resumes": {"swe": "x"}, "weights": BOOST_WEIGHTS}
    return score_posting({**base, **settings}, POSTING, "k", client)


def test_preferences_cannot_lift_a_weak_resume_fit_past_the_boost():
    weak = (35, 70, 25, 90)  # resume fit 44; location 90, mode 80 and yoe 100 would make it 66

    capped = _score_with_boost(weak, max_preference_boost=10)
    assert (capped["total"], capped["resume_fit"], capped["fit_capped"]) == (54, 44, True)
    assert capped["label"] == "WEAK MATCH"
    assert capped["yoe_capped"] is False

    assert _score_with_boost(weak, max_preference_boost=0)["total"] == 44
    for no_limit in ({}, {"max_preference_boost": None}, {"max_preference_boost": "lots"}):
        free = _score_with_boost(weak, **no_limit)
        assert (free["total"], free["fit_capped"]) == (66, False)


def test_a_good_resume_fit_is_not_changed_by_the_boost():
    result = _score_with_boost((80, 80, 80, 80), max_preference_boost=10)
    assert (result["total"], result["resume_fit"], result["fit_capped"]) == (86, 80, False)


def test_score_embed_shows_the_models_places_and_the_fit_cap():
    result = {"total": 54, "resume": "swe", "model": "m", "work_mode": "hybrid", "office_days_per_week": None,
              "location_match": None, "locations": ["Winnipeg", "London"], "seniority": "unknown",
              "salary": None, "tags": [], "strengths": [], "gaps": [], "resume_fit": 44, "fit_capped": True,
              "sub": {"skills": 35}}

    embed = build_score_embed({"company": "A", "title": "B", "location": "Toronto, ON"}, result, "Sid")

    fields = {f["name"]: f["value"] for f in embed["fields"]}
    assert fields["Location"] == "Winnipeg, London"
    assert "resume fit is only 44" in fields["Scores"]


def test_score_posting_model_override():
    client = FakeClient(_gemini_response(_answer(swe=(1, 1, 1, 1), data=(1, 1, 1, 1))))
    result = score_posting(SETTINGS, POSTING, "k", client, model="gemini-3.1-flash-lite")
    assert result["model"] == "gemini-3.1-flash-lite"
    assert "gemini-3.1-flash-lite:generateContent" in client.requests[0][1]


def test_score_posting_asks_once_more_after_an_unusable_answer():
    good = _answer(swe=(80, 80, 80, 80), data=(10, 10, 10, 10))
    calls = []
    client = FakeClient(_gemini_response({"resumes": []}), _gemini_response(good))

    result = score_posting(SETTINGS, POSTING, "k", client, on_call=lambda: calls.append(1))

    assert result["resume"] == "swe"
    assert len(calls) == 2  # each request counts against the daily cap


def test_score_posting_gives_up_after_two_unusable_answers():
    client = FakeClient(_gemini_response("nope"), _gemini_response({"resumes": []}))
    with pytest.raises(ScoringError):
        score_posting(SETTINGS, POSTING, "k", client)


def test_score_posting_needs_a_resume():
    with pytest.raises(ScoringError):
        score_posting({**SETTINGS, "resumes": {}}, POSTING, "k", FakeClient())


# ---- the Discord card ----


def test_score_embed():
    item = {"company": "Acme", "title": "Software Engineer", "url": JOB_URL,
            "location": "Toronto, ON", "posted_date": "2026-12-08T10:00:00Z"}
    result = {
        "total": 79, "resume": "swe", "model": "gemini-3.8-flash", "work_mode": "hybrid",
        "office_days_per_week": 2, "location_match": "Toronto, ON", "seniority": "junior",
        "salary": "$80k", "tags": ["python"], "strengths": ["a", "b"], "gaps": ["x", "y", "z"],
        "sub": {"skills": 85, "experience": 70, "role": 80, "education": 90, "location": 90,
                "work_mode": 85},
    }

    embed = build_score_embed(item, result, "Sid")

    assert embed["title"] == "Acme - Software Engineer"
    assert embed["url"] == JOB_URL
    assert embed["description"].startswith("**79% · GOOD MATCH** · best resume: swe")
    assert embed["color"] == label_for(79)[1]
    fields = {f["name"]: f["value"] for f in embed["fields"]}
    assert fields["Work mode"] == "Hybrid · 2 days in office"
    assert fields["Location"] == "Toronto, ON"
    assert fields["Salary"] == "$80k"
    assert fields["Seniority"] == "Junior"
    assert fields["Posted"] == "2026-12-08"
    assert fields["Gaps"] == "• x\n• y"  # two at most
    assert "Skills 85" in fields["Scores"] and "Mode 85" in fields["Scores"]
    assert "YOE" not in fields["Scores"]  # a score saved before years existed has none
    assert "Experience asked" not in fields
    assert embed["footer"]["text"] == "Profile: Sid · gemini-3.8-flash"


def test_score_embed_shows_the_years_asked_and_the_cap():
    item = {"company": "Acme", "title": "Dev", "url": JOB_URL, "location": "Toronto, ON"}
    result = {
        "total": 60, "resume": "swe", "model": "m", "work_mode": "unknown", "office_days_per_week": None,
        "location_match": None, "seniority": "unknown", "salary": None, "tags": [], "strengths": [],
        "gaps": [], "years_experience_min": 5, "yoe_capped": True,
        "sub": {"skills": 100, "experience": 0, "role": 0, "education": 0, "location": 90,
                "work_mode": 60, "yoe": 10},
    }

    fields = {f["name"]: f["value"] for f in build_score_embed(item, result, "Sid")["fields"]}
    assert fields["Experience asked"] == "5 years"
    assert "YOE 10" in fields["Scores"] and "capped" in fields["Scores"]

    fields = {
        f["name"]: f["value"]
        for f in build_score_embed(item, {**result, "years_experience_min": 1, "yoe_capped": False}, "Sid")["fields"]
    }
    assert fields["Experience asked"] == "1 year"
    assert "capped" not in fields["Scores"]


def test_score_embed_without_optional_facts():
    result = {"total": 50, "resume": "swe", "model": "m", "work_mode": "unknown",
              "office_days_per_week": None, "location_match": None, "seniority": "unknown",
              "salary": None, "tags": [], "strengths": [], "gaps": [], "sub": {}}
    embed = build_score_embed({"company": "A", "title": "B", "location": "Calgary"}, result, "Sid")
    names = [f["name"] for f in embed["fields"]]
    assert names == ["Location", "Work mode", "Scores"]
    assert embed["fields"][0]["value"] == "Calgary"
    assert embed["fields"][1]["value"] == "Not stated"


# ---- the pipeline: Discover, Extract and the scorer (moto) ----


@pytest.fixture
def env(monkeypatch):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)

    with mock_aws():
        ddb = boto3.resource("dynamodb", region_name="us-east-1")
        ddb.create_table(
            TableName="jobs-test",
            KeySchema=[{"AttributeName": "url_hash", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "url_hash", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket=CONFIG_BUCKET)
        s3.create_bucket(Bucket=POSTINGS_BUCKET)
        sqs = boto3.client("sqs", region_name="us-east-1")
        queues = {
            name: sqs.create_queue(QueueName=f"{name}-test", Attributes={"VisibilityTimeout": "0"})["QueueUrl"]
            for name in ("scrape", "discord", "score")
        }
        boto3.client("ssm", region_name="us-east-1").put_parameter(
            Name="/job-alerts/gemini-api-key", Value="test-key", Type="SecureString"
        )

        monkeypatch.setenv("JOBS_TABLE_NAME", "jobs-test")
        monkeypatch.setenv("CONFIG_BUCKET", CONFIG_BUCKET)
        monkeypatch.setenv("POSTINGS_BUCKET", POSTINGS_BUCKET)
        monkeypatch.setenv("SCRAPE_QUEUE_URL", queues["scrape"])
        monkeypatch.setenv("DISCORD_QUEUE_URL", queues["discord"])
        monkeypatch.setenv("SCORE_QUEUE_URL", queues["score"])
        monkeypatch.setenv("SQS_MAX_DELAY_SECONDS", "0")
        monkeypatch.setenv("GEMINI_API_KEY_PARAM", "/job-alerts/gemini-api-key")
        monkeypatch.setenv("SCORE_SPACING_SECONDS", "0")

        yield SimpleNamespace(ddb=ddb, s3=s3, sqs=sqs, queues=queues,
                              table=ddb.Table("jobs-test"), store=DynamoJobStore("jobs-test"))


def _put_json(s3, key, obj):
    s3.put_object(Bucket=CONFIG_BUCKET, Key=key, Body=json.dumps(obj).encode("utf-8"))


def _add_profile(env, profile_id="sid", resumes=None, **scoring_overrides):
    scoring_block = {
        "enabled": True,
        "model": "gemini-3.8-flash",
        "webhook_url": SCORING_WEBHOOK,
        "threshold": 70,
        "max_per_day": 100,
        "preferences": PREFERENCES,
        **scoring_overrides,
    }
    _put_json(env.s3, f"profiles/{profile_id}/config.json", {
        "profile_name": profile_id.title(),
        "title_keywords": ["engineer"],
        "blacklist": [],
        "location_keywords": ["toronto"],
        "boards_file": f"profiles/{profile_id}/boards.json",
        "discord_webhook_url": "https://discord.test/webhook/regular",
        "scoring": scoring_block,
    })
    _put_json(env.s3, f"profiles/{profile_id}/boards.json",
              {"greenhouse": [{"name": "Acme", "url": "https://boards.greenhouse.io/acme"}]})
    for name, text in (resumes if resumes is not None else {"swe.md": "# SWE\nPython, AWS"}).items():
        env.s3.put_object(Bucket=CONFIG_BUCKET, Key=f"profiles/{profile_id}/resumes/{name}",
                          Body=text.encode("utf-8"))


def _watcher(profile_id="sid", **extra):
    return {"profile_id": profile_id, "title_keywords": ["engineer"], "blacklist": [],
            "location_keywords": ["toronto"], "desc_keywords": [], "seed_mode": False,
            "scoring": True, **extra}


def _run_extract(env, monkeypatch, *watchers, description="Build Python services on AWS."):
    monkeypatch.setattr(handlers, "extract_job", lambda url, proxy_url=None, deadline=None: {
        "method": "greenhouse_api", "url": url, "title": "Software Engineer",
        "location": "Toronto, ON", "workplace_type": "Hybrid",
        "posted_date": "2026-12-09", "description": description,
    })
    body = {"company": "Acme", "url": JOB_URL, "profiles": list(watchers)}
    return handlers.extract_handler({"Records": [{"messageId": "m1", "body": json.dumps(body)}]}, None)


def _score_messages(env):
    resp = env.sqs.receive_message(QueueUrl=env.queues["score"], MaxNumberOfMessages=10)
    return [json.loads(m["Body"]) for m in resp.get("Messages", [])]


def _queue_depth(env, name="score"):
    attrs = env.sqs.get_queue_attributes(
        QueueUrl=env.queues[name],
        AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesDelayed"],
    )["Attributes"]
    return int(attrs["ApproximateNumberOfMessages"]), int(attrs["ApproximateNumberOfMessagesDelayed"])


def test_discover_tells_extract_which_profiles_score(env, monkeypatch):
    _add_profile(env, "sid")
    _add_profile(env, "family", enabled=False)
    monkeypatch.setattr(handlers, "fetch_board_listings", lambda *a, **kw: [
        {"url": JOB_URL, "title": "Software Engineer", "location": "Toronto, ON", "workplace_type": None},
    ])

    handlers.discover_handler({}, None)

    msgs = env.sqs.receive_message(QueueUrl=env.queues["scrape"])["Messages"]
    flags = {p["profile_id"]: p["scoring"] for p in json.loads(msgs[0]["Body"])["profiles"]}
    assert flags == {"sid": True, "family": False}


def test_extract_queues_matched_scoring_profiles_and_saves_the_description_once(env, monkeypatch):
    res = _run_extract(
        env, monkeypatch,
        _watcher("sid"),
        _watcher("family"),
        _watcher("off", scoring=False),            # scoring not enabled
        _watcher("seeding", seed_mode=True),       # seed mode sends nothing
        _watcher("nomatch", title_keywords=["nurse"]),  # did not pass its filters
        {**_watcher("old"), "scoring": None},      # message from before the flag existed
    )

    assert res == {"batchItemFailures": []}
    msgs = _score_messages(env)
    assert sorted(m["profile_id"] for m in msgs) == ["family", "sid"]
    assert msgs[0] == {**msgs[0], "url_hash": URL_HASH, "company": "Acme", "title": "Software Engineer",
                       "location": "Toronto, ON", "workplace_type": "Hybrid", "url": JOB_URL,
                       "posted_date": "2026-12-09", "description_key": f"descriptions/{URL_HASH}.txt"}
    keys = [o["Key"] for o in env.s3.list_objects_v2(Bucket=POSTINGS_BUCKET)["Contents"]]
    assert keys == [f"descriptions/{URL_HASH}.txt"]
    body = env.s3.get_object(Bucket=POSTINGS_BUCKET, Key=keys[0])["Body"].read().decode()
    assert body == "Build Python services on AWS."
    # The regular alerts are unchanged
    alerts = env.sqs.receive_message(QueueUrl=env.queues["discord"], MaxNumberOfMessages=10)["Messages"]
    assert sorted(json.loads(m["Body"])["profile_id"] for m in alerts) == ["family", "off", "old", "sid"]


def test_extract_does_not_queue_a_posting_without_a_description(env, monkeypatch):
    _run_extract(env, monkeypatch, _watcher(), description="  ")
    assert _score_messages(env) == []


def test_a_scoring_failure_never_fails_the_extraction(env, monkeypatch):
    monkeypatch.delenv("POSTINGS_BUCKET")  # the description cannot be saved

    res = _run_extract(env, monkeypatch, _watcher())

    assert res == {"batchItemFailures": []}
    assert _score_messages(env) == []
    assert len(env.sqs.receive_message(QueueUrl=env.queues["discord"])["Messages"]) == 1


class FakeGemini:
    """Replaces scoring.call_gemini; answers in turn and records each call's key and prompt."""

    def __init__(self, *answers):
        self.answers = list(answers)
        self.calls = []

    def __call__(self, api_key, model, prompt, schema, client):
        self.calls.append({"api_key": api_key, "model": model, "prompt": prompt})
        answer = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
        if isinstance(answer, Exception):
            raise answer
        return answer, {}


def _fake_discord(monkeypatch, status=204):
    posted = []

    def post(url, json, timeout=10):
        posted.append((url, json))
        return SimpleNamespace(status_code=status)

    monkeypatch.setattr(handlers.cffi_requests, "post", post)
    return posted


def _ready_to_score(env, monkeypatch, **scoring_overrides):
    """A profile with scoring on, and one posting extracted and waiting in ScoreQueue."""
    _add_profile(env, **scoring_overrides)
    _run_extract(env, monkeypatch, _watcher())
    # Empty the regular alerts queue so only scored posts are checked below
    env.sqs.purge_queue(QueueUrl=env.queues["discord"])


def test_scorer_saves_the_score_and_posts_a_good_match_once(env, monkeypatch):
    _ready_to_score(env, monkeypatch)
    gemini = FakeGemini(_answer(work_mode="hybrid", days=2, swe=(90, 80, 90, 90)))
    monkeypatch.setattr(scoring, "call_gemini", gemini)
    posted = _fake_discord(monkeypatch)

    stats = handlers.score_handler({}, None)

    assert stats == {"scored": 1, "posted": 1}
    assert gemini.calls[0]["api_key"] == "test-key"  # read from SSM
    assert "# SWE\nPython, AWS" in gemini.calls[0]["prompt"]
    assert "Build Python services on AWS." in gemini.calls[0]["prompt"]
    [(url, payload)] = posted
    assert url == SCORING_WEBHOOK
    assert payload["embeds"][0]["description"].startswith("**87% · EXCELLENT MATCH** · best resume: swe")

    row = env.table.get_item(Key={"url_hash": URL_HASH})["Item"]
    assert row["scores"]["sid"]["total"] == 87
    assert row["scores"]["sid"]["resume"] == "swe"
    assert row["score_notified_profiles"] == {"sid"}
    assert row["is_active"] is True  # scoring never touches is_active
    assert _queue_depth(env) == (0, 0)
    assert env.store.score_quota_used("sid", handlers.datetime.now(handlers.timezone.utc).date().isoformat()) == 1

    # Redelivered or queued again: already posted, so nothing happens
    env.sqs.send_message(QueueUrl=env.queues["score"], MessageBody=json.dumps(
        {"profile_id": "sid", "url_hash": URL_HASH, "description_key": f"descriptions/{URL_HASH}.txt"}))
    assert handlers.score_handler({}, None) == {"skipped": 1}
    assert len(gemini.calls) == 1 and len(posted) == 1


def test_scorer_saves_a_score_below_the_threshold_without_posting(env, monkeypatch):
    _ready_to_score(env, monkeypatch, threshold=95)
    monkeypatch.setattr(scoring, "call_gemini", FakeGemini(_answer(swe=(90, 80, 90, 90))))
    posted = _fake_discord(monkeypatch)

    assert handlers.score_handler({}, None) == {"scored": 1}

    assert posted == []
    row = env.table.get_item(Key={"url_hash": URL_HASH})["Item"]
    assert row["scores"]["sid"]["total"] == 87
    assert "score_notified_profiles" not in row
    assert _queue_depth(env) == (0, 0)


def test_scorer_keeps_one_score_per_profile(env, monkeypatch):
    _add_profile(env, "sid")
    _add_profile(env, "family")
    _run_extract(env, monkeypatch, _watcher("sid"), _watcher("family"))
    monkeypatch.setattr(scoring, "call_gemini", FakeGemini(_answer(swe=(10, 10, 10, 10))))
    _fake_discord(monkeypatch)

    assert handlers.score_handler({}, None) == {"scored": 2}

    scores = env.table.get_item(Key={"url_hash": URL_HASH})["Item"]["scores"]
    assert set(scores) == {"sid", "family"}


def test_a_failed_discord_post_is_retried_without_asking_gemini_again(env, monkeypatch):
    _ready_to_score(env, monkeypatch)
    gemini = FakeGemini(_answer(swe=(90, 80, 90, 90)))
    monkeypatch.setattr(scoring, "call_gemini", gemini)

    _fake_discord(monkeypatch, status=500)
    assert handlers.score_handler({}, None) == {"scored": 1, "failed": 1}
    assert _queue_depth(env) == (1, 0)  # the message stays for the next run

    posted = _fake_discord(monkeypatch, status=204)
    assert handlers.score_handler({}, None) == {"posted": 1}
    assert len(gemini.calls) == 1
    assert len(posted) == 1
    assert _queue_depth(env) == (0, 0)


def test_an_unusable_answer_leaves_the_message_for_a_retry(env, monkeypatch):
    _ready_to_score(env, monkeypatch)
    gemini = FakeGemini(ScoringError("bad answer"))
    monkeypatch.setattr(scoring, "call_gemini", gemini)

    assert handlers.score_handler({}, None) == {"failed": 1}

    assert len(gemini.calls) == 1
    assert _queue_depth(env) == (1, 0)
    assert "scores" not in env.table.get_item(Key={"url_hash": URL_HASH})["Item"]


def test_an_unavailable_api_stops_the_run_and_puts_the_message_back(env, monkeypatch):
    _add_profile(env)
    _run_extract(env, monkeypatch, _watcher())
    env.sqs.send_message(QueueUrl=env.queues["score"], MessageBody=json.dumps(_score_messages(env)[0]))
    gemini = FakeGemini(ScorerUnavailable("HTTP 429"))
    monkeypatch.setattr(scoring, "call_gemini", gemini)

    stats = handlers.score_handler({}, None)

    assert stats == {"stopped": 1, "deferred": 1}
    assert len(gemini.calls) == 1  # the second message was not tried
    # One message untouched, one put back with a delay (as a new message, so no retry is used)
    assert _queue_depth(env) == (1, 1)


def test_a_missing_api_key_stops_the_run(env, monkeypatch):
    _ready_to_score(env, monkeypatch)
    monkeypatch.setenv("GEMINI_API_KEY_PARAM", "/job-alerts/not-created")
    gemini = FakeGemini(_answer())
    monkeypatch.setattr(scoring, "call_gemini", gemini)

    assert handlers.score_handler({}, None) == {"stopped": 1, "deferred": 1}
    assert gemini.calls == []


def test_the_daily_cap_defers_postings_until_the_next_day(env, monkeypatch):
    _ready_to_score(env, monkeypatch, max_per_day=1)
    env.sqs.send_message(QueueUrl=env.queues["score"], MessageBody=json.dumps(
        {"profile_id": "sid", "url_hash": "other-posting", "description_key": "descriptions/x.txt"}))
    gemini = FakeGemini(_answer(swe=(10, 10, 10, 10)))
    monkeypatch.setattr(scoring, "call_gemini", gemini)
    _fake_discord(monkeypatch)

    stats = handlers.score_handler({}, None)

    assert stats == {"scored": 1, "deferred": 1}
    assert len(gemini.calls) == 1
    assert _queue_depth(env) == (0, 1)
    # The counter is a row Cleanup deletes like any other inactive row
    day = handlers.datetime.now(handlers.timezone.utc).date().isoformat()
    counter = env.table.get_item(Key={"url_hash": f"#score-quota#sid#{day}"})["Item"]
    assert counter["used"] == 1 and counter["is_active"] is False and counter["first_seen_at"]


def test_the_run_stops_at_score_max_per_run(env, monkeypatch):
    _ready_to_score(env, monkeypatch, threshold=101)
    for _ in range(3):
        env.sqs.send_message(QueueUrl=env.queues["score"], MessageBody=json.dumps(_score_messages(env)[0]))
    monkeypatch.setenv("SCORE_MAX_PER_RUN", "2")
    gemini = FakeGemini(_answer())
    monkeypatch.setattr(scoring, "call_gemini", gemini)

    handlers.score_handler({}, None)

    assert _queue_depth(env) == (2, 0)  # 4 queued, 2 taken
    assert len(gemini.calls) == 1  # the second copy reused the saved score


def test_a_profile_without_resumes_waits(env, monkeypatch):
    _add_profile(env, resumes={})
    _run_extract(env, monkeypatch, _watcher())
    gemini = FakeGemini(_answer())
    monkeypatch.setattr(scoring, "call_gemini", gemini)

    assert handlers.score_handler({}, None) == {"deferred": 1}
    assert gemini.calls == []
    assert _queue_depth(env) == (0, 1)


def test_messages_for_a_profile_with_scoring_turned_off_are_dropped(env, monkeypatch):
    _add_profile(env)
    _run_extract(env, monkeypatch, _watcher())
    _add_profile(env, enabled=False)
    gemini = FakeGemini(_answer())
    monkeypatch.setattr(scoring, "call_gemini", gemini)

    assert handlers.score_handler({}, None) == {"skipped": 1}
    assert gemini.calls == []
    assert _queue_depth(env) == (0, 0)


def test_an_empty_queue_is_a_quiet_run(env, monkeypatch):
    assert handlers.score_handler({}, None) == {}


def test_dry_run_scores_a_url_and_writes_nothing(env, monkeypatch):
    _add_profile(env, enabled=False, resumes={"swe.md": "SWE", "data.txt": "DATA", "notes.pdf": "x"})
    monkeypatch.setattr(handlers, "extract_job", lambda url, proxy_url=None, deadline=None: {
        "url": url, "title": "Software Engineer", "location": "Remote - Canada",
        "workplace_type": "Remote", "description": "Python.",
    })
    gemini = FakeGemini(_answer(work_mode="remote", days=None, swe=(90, 90, 90, 90), data=(20, 20, 20, 20)))
    monkeypatch.setattr(scoring, "call_gemini", gemini)
    posted = _fake_discord(monkeypatch)

    result = handlers.score_handler(
        {"dry_run": True, "profile_id": "sid", "url": JOB_URL, "model": "gemini-3.1-flash-lite"}, None
    )

    assert result["total"] == 93  # (30+20+15+5)*90/100 + 15*100/100 + 15*100/100 = 93
    assert result["resume"] == "swe"
    assert result["location_match"] == "Remote"
    assert gemini.calls[0]["model"] == "gemini-3.1-flash-lite"
    assert "=== RESUME id: data ===" in gemini.calls[0]["prompt"]
    assert "RESUME id: notes" not in gemini.calls[0]["prompt"]  # only .md and .txt files are resumes
    assert posted == []
    assert env.table.scan()["Items"] == []
    assert _queue_depth(env) == (0, 0)


def test_save_score_never_creates_a_row(env):
    with pytest.raises(Exception, match="ConditionalCheckFailed"):
        env.store.save_score("no-such-row", "sid", {"total": 1})
    assert env.table.scan()["Items"] == []
