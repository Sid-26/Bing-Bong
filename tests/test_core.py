from extract import parse_json_ld
from filters import find_keyword_hits, matches_location, matches_title
from utils import canonicalize_url, hash_url


TITLE_KWS = ["ml", "software", "developer", "analyst", "service desk"]
SENIORITY_FLAGS = ["senior", "sr", "lead", "ii", "iv", "vi", "co-op", "intern"]
LOCATIONS = ["ontario", "toronto", "remote"]


def test_title_word_boundaries_prevent_false_rejections():
    # "vi" must not reject "Service Desk"; "iv" must not reject "Creative"
    assert matches_title("IT Service Desk Analyst", TITLE_KWS, SENIORITY_FLAGS)
    assert matches_title("Creative Software Developer", TITLE_KWS, SENIORITY_FLAGS)
    # "ml" must not match inside "HTML"
    assert not matches_title("HTML Designer", ["ml"], SENIORITY_FLAGS)


def test_seniority_flags_block_senior_and_roman_numerals():
    assert not matches_title("Senior Software Developer", TITLE_KWS, SENIORITY_FLAGS)
    assert not matches_title("Sr. Data Analyst", TITLE_KWS, SENIORITY_FLAGS)
    assert not matches_title("Software Developer II", TITLE_KWS, SENIORITY_FLAGS)
    assert not matches_title("Software Developer (Co-op)", TITLE_KWS, SENIORITY_FLAGS)


def test_location_two_stage_rules():
    # Stage 1 (allow_missing=True): ambiguous Workday strings pass through
    assert matches_location("2 Locations", None, LOCATIONS, allow_missing=True)
    # Stage 2 (allow_missing=False): ambiguous or missing locations are rejected
    assert not matches_location("2 Locations", None, LOCATIONS, allow_missing=False)
    assert not matches_location(None, None, LOCATIONS, allow_missing=False)

    # Province code ON and Schema.org TELECOMMUTE match
    assert matches_location("Waterloo, ON, Canada", None, LOCATIONS)
    assert matches_location("United States", "TELECOMMUTE", LOCATIONS)
    assert not matches_location("New York, NY", None, LOCATIONS)


def test_canonicalize_url_strips_tracking_params():
    u1 = "https://Boards.Greenhouse.io/acme/jobs/123/?utm_source=linkedin&gh_src=abc"
    u2 = "https://boards.greenhouse.io/acme/jobs/123"
    assert canonicalize_url(u1) == u2
    assert hash_url(canonicalize_url(u1)) == hash_url(canonicalize_url(u2))


def test_parse_json_ld_merges_multiple_locations():
    html_doc = """
    <html><head>
      <script type="application/ld+json">
      {
        "@context": "https://schema.org",
        "@type": "JobPosting",
        "title": "Junior Software Developer",
        "identifier": {"value": "REQ-42"},
        "jobLocationType": "TELECOMMUTE",
        "jobLocation": [
          {"@type": "Place", "address": {"addressLocality": "New York", "addressRegion": "NY"}},
          {"@type": "Place", "address": {"addressLocality": "Toronto", "addressRegion": "ON"}}
        ],
        "description": "&lt;p&gt;Build APIs with Python and AWS.&lt;/p&gt;"
      }
      </script>
    </head></html>
    """
    job = parse_json_ld(html_doc, "https://example.com/jobs/42", method="stealth_jsonld")
    assert job is not None
    assert job["title"] == "Junior Software Developer"
    assert job["req_id"] == "REQ-42"
    assert "Toronto, ON" in job["location"]
    assert "Python and AWS" in job["description"]
    assert find_keyword_hits(job["description"], ["python", "java"]) == ["python"]