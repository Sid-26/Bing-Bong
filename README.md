# Bing Bong - The Job Alerts Pipeline

[![CI/CD](https://github.com/Sid-26/job-alerts-pipeline/actions/workflows/ci.yml/badge.svg?branch=live)](https://github.com/Sid-26/job-alerts-pipeline/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

I used to check sites like LinkedIn and other job boards and realized a lot of jobs are stale or fake. So I made a serverless pipeline that monitors real company job boards and sends me an alert as soon as there is a posting via a Discord webhook. This is scheduled to run every 15 minutes and give me filtered postings based on keywords; this was made primarily with AWS. It's called BingBong because of an inside joke with friends. 

<img src="./example.png" alt="Example Output" width="300">


**Cloud:** Event-driven serverless pipeline (AWS Lambda on Python 3.14 / arm64, SQS, DynamoDB, S3, EventBridge Scheduler, CloudWatch Logs, AWS SAM, GitHub Actions)

**Core Libraries:** `boto3`, `curl_cffi`, `beautifulsoup4`, `lxml`

## Contents

- [Features](#features)
- [Architecture](#architecture)
- [Repository structure](#repository-structure)
- [Configuration](#configuration)
- [Local setup](#local-setup)
- [Deploying to AWS](#deploying-to-aws)
- [Operating it](#operating-it)
- [Tests and CI/CD](#tests-and-cicd)
- [Known limitations](#known-limitations)
- [License](#license)

## Features

- **Direct ATS API ingestion:** Supports five board types (Workday, Greenhouse, Lever, Oracle Recruiting Cloud, and SuccessFactors / server-rendered HTML or XML sitemaps), querying internal JSON endpoints directly instead of running headless browsers.
- **Two-stage filtering:** Runs a cheap Stage 1 pass on listing metadata (age, title, location) before fetching full job pages for Stage 2 description and strict location verification.
- **O(1) deduplication and idempotent alerts:** Canonicalizes every URL and hashes it as a DynamoDB partition key so each posting is evaluated and alerted at most once per profile, even across SQS redeliveries.
- **Multi-profile fan-out:** Supports multiple users with independent keywords, boards, and Discord webhooks on one shared stack, while fetching shared boards only once per cycle.
- **Config-driven in S3:** Filter rules, age windows, board lists, and webhooks live in versioned S3 JSON files read on every run, so updates require zero redeploys.
- **Seed mode:** Populates DynamoDB with currently open roles without firing Discord alerts when onboarding a new profile or company.
- **Fault-isolated and backpressured:** Decoupled SQS queues with Dead-Letter Queues (DLQs), bounded Lambda concurrency, randomized scrape delays, and `Retry-After`-aware exponential backoff.
- **Centralized observability:** Dedicated CloudWatch Log Groups per Lambda function with 14-day retention capture board fetch failures, ignored Workday facet keys, SQS batch errors, and extraction fallbacks.

## Architecture

```mermaid
flowchart LR
    SCH1["EventBridge Scheduler<br/>every 15 min"] --> D["Discover Lambda"]
    CFG[("S3 config bucket<br/>profiles + boards")] --> D
    D -- "Stage 1: age, title, location<br/>then dedupe lookup" --> DB[("DynamoDB<br/>JobsTable")]
    D -- "new postings" --> Q1[["ScrapeJobsQueue"]]
    Q1 --> E["Extract Lambda"]
    Q1 -. "3 failed receives" .-> DLQ1[["ScrapeJobsDLQ"]]
    E -- "Stage 2: full posting<br/>record evaluation" --> DB
    E -- "matches" --> Q2[["DiscordNotifyQueue"]]
    Q2 --> N["Notify Lambda"]
    Q2 -. "5 failed receives" .-> DLQ2[["DiscordNotifyDLQ"]]
    CFG --> N
    N -- "embeds" --> W["Discord webhook"]
    N -- "mark notified" --> DB
    SCH2["EventBridge Scheduler<br/>daily"] --> C["Cleanup Lambda"]
    C -- "delete old inactive rows" --> DB
```
### Architecture Overview

Instead of running a single monolithic scraper, the pipeline decouples discovery, extraction, notification, and retention across four zip-packaged AWS Lambda functions (256 MB RAM, Python 3.14, `arm64`) connected by SQS queues, DynamoDB, S3, and CloudWatch Logs.

- **Discovery & Ingestion (Direct ATS APIs):** EventBridge Scheduler triggers the **Discover** Lambda every 15 minutes (3-minute flexible window). Discover reads active profile configs and board lists from a private S3 bucket, groups identical boards (same URL, Workday facets, and search text) so each endpoint is fetched once, and queries reverse-engineered/public ATS JSON APIs directly.
- **Extraction & Anti-WAF (`curl_cffi`):** New postings flow through `ScrapeJobsQueue` with randomized delivery delays (up to 300 s) to smooth traffic spikes. The **Extract** Lambda (max concurrency 4) fetches full job details via `curl_cffi` impersonating Chrome's TLS fingerprint, falling back from ATS APIs to JSON-LD and visible DOM text, with jittered backoff and a hard 10-second pre-timeout deadline so cleanup bookkeeping always completes.
- **Two-Stage Transformation (Compiled Regex):** Stage 1 filters listings by posting age, compiled word-boundary title/blacklist regexes, and location before queueing. Stage 2 re-validates the full extracted posting with strict location checks and optional description keyword matching.
- **Load, Deduplication & Retention (O(1) DynamoDB):** Every posting is indexed in DynamoDB (`JobsTable`, provisioned 5 RCU / 5 WCU) by the SHA-256 hash of its canonicalized URL (tracking parameters stripped). Discover checks candidate URLs via `BatchGetItem` (100 keys per call) for O(1) per-key deduplication, Extract records `evaluated_profiles` and `matched_profiles`, and a daily **Cleanup** Lambda deletes inactive rows older than 14 days (capped at 500 deletes per run to stay within provisioned write capacity).
- **Batched Delivery & Fault Isolation:** Matched roles land on `DiscordNotifyQueue`. The **Notify** Lambda (max concurrency 2, 30 s batching window) fetches each profile's webhook from S3, drops duplicates using `notified_profiles`, and posts up to 10 embeds per Discord webhook call. Poison messages route to `ScrapeJobsDLQ` (after 3 receives) or `DiscordNotifyDLQ` (after 5 receives) with 14-day retention.
- **Observability & Logging (CloudWatch Logs):** Each of the four Lambda functions streams execution logs and stack traces to its own CloudWatch Log Group (`/aws/lambda/<function-name>`) with a 14-day retention policy to keep storage inside the free tier. Warning and exception logs surface failing career boards, silently ignored Workday facet keys, empty JS-shell responses, and SQS or Discord delivery errors without halting the rest of the pipeline.

### How a posting moves through the system

1. **Schedule.** EventBridge Scheduler invokes **Discover** every 15 minutes (with a 3-minute flexible window).
2. **Load config.** Discover lists the profile folders in the S3 config bucket and loads each active profile's `config.json` and boards file. A profile with a missing or invalid file is skipped and logged, so one bad profile cannot stop the others.
3. **Fetch listings once per board.** Profiles that watch the same board (same URL, facets and search text) share a single fetch. Each ATS has its own fetcher (see the table below).
4. **Stage 1 filter.** Using only what the listing shows (title, location, age when the board provides one), Discover drops what a profile does not want, then asks DynamoDB which URLs that profile has already evaluated. Nothing is fetched for postings that fail here or are already known.
5. **Enqueue.** Each new posting becomes one SQS message with a random delay of up to `SQS_MAX_DELAY_SECONDS` (300 s when deployed), which spreads the load on the career sites. The message carries every interested profile's filter settings, so Extract never has to read S3.
6. **Extract.** **Extract** fetches the full posting (ATS JSON API first, then the page's JSON-LD or visible text), runs the **Stage 2 filter** (age from the posting's own date, title, strict location, description keywords), and writes a small evaluation row to DynamoDB. Every profile that passed gets a message on the Discord queue, unless it is in seed mode.
7. **Notify.** **Notify** reads up to 10 messages (or waits 30 s), groups them by profile, drops alerts already sent, posts up to 10 embeds per webhook call and records `notified_profiles` in DynamoDB.
8. **Clean up.** Once a day **Cleanup** deletes rows that are marked inactive and were first seen more than 14 days ago.

### Components

| Function | Handler | Triggered by | Timeout | Concurrency |
|---|---|---|---|---|
| Discover | `handlers.discover_handler` | Scheduler, `rate(15 minutes)` | 300 s | n/a (scheduled) |
| Extract | `handlers.extract_handler` | SQS `ScrapeJobsQueue`, batch size 1 | 120 s | max 4 |
| Notify | `handlers.notify_handler` | SQS `DiscordNotifyQueue`, batch up to 10, 30 s window | 20 s | max 2 |
| Cleanup | `handlers.cleanup_handler` | Scheduler, `rate(1 day)` | 300 s | n/a (scheduled) |

All four are zip-packaged Lambdas on Python 3.14 / arm64 with 256 MB of memory, defined in [`template.yaml`](template.yaml). Log groups keep 14 days of logs.

| Queue | Visibility timeout | Dead-letter queue after | DLQ retention |
|---|---|---|---|
| `ScrapeJobsQueue` | 720 s | 3 receives | 14 days |
| `DiscordNotifyQueue` | 90 s | 5 receives | 14 days |

### Supported job boards

The fetcher is chosen from the board URL's host, not from the group name in the boards file.

| Board type | Recognised by | Listings (Discover) | Posting (Extract) | Age shown at Stage 1 |
|---|---|---|---|---|
| Greenhouse | `greenhouse.io` | `boards-api.greenhouse.io/v1/boards/<token>/jobs` | the same API for one job | yes (`updated_at`) |
| Lever | `jobs.lever.co`, `jobs.eu.lever.co` | `api.lever.co/v0/postings/<site>` (EU host too) | the same API for one posting | yes (`createdAt`) |
| Workday | `myworkdayjobs.com` | CXS search `POST /wday/cxs/<tenant>/<site>/jobs`, 20 per page, with facets | CXS job-detail `GET` | yes (the "Posted N days ago" text) |
| Oracle Recruiting Cloud | `oraclecloud.com/.../sites/<n>` | `hcmRestApi` `recruitingCEJobRequisitions` | `recruitingCEJobRequisitionDetails` | no |
| SuccessFactors and other server-rendered pages | any other URL | job-like links on the page, or `<urlset>` sitemap entries | JSON-LD, else the page's visible text | no |

Pages that show no location text (SuccessFactors) get one from the posting link's slug, for example `.../job/Toronto-Business-Analyst-ON/123` gives `Toronto, ON`. Whether that place is wanted is still decided by your `location_keywords`.

All HTTP goes through a `curl_cffi` session that impersonates Chrome's TLS fingerprint, because plain `requests` or `urllib` calls are often rejected by career sites. It retries 429 and 503 responses with jittered exponential backoff, honours `Retry-After` (capped at 30 s), and can route through a proxy (`proxy_url` on a board, or the `PROXY_URL` environment variable).

### The filters

| Rule | Stage 1 (listing) | Stage 2 (full posting) |
|---|---|---|
| Age (`max_age_days`) | from the listing's age, when the board shows one | from the posting's own date |
| Title | at least one `title_keywords` match and no `blacklist` match | same |
| Location | `location_keywords`; a missing or vague location such as "2 Locations" passes | `location_keywords`; a missing location fails |
| Description | not applied | `desc_keywords`, when set, need at least one hit |

Keywords match whole words, case-insensitively. If `ontario` is in `location_keywords`, a standalone `ON` in a location (for example `Ottawa, ON`) also counts, and a workplace type of "telecommute" counts as `remote`. An empty list means "no restriction" for that rule. A posting with no readable date is never dropped for age.

**Location on Workday boards.** Workday can filter by place on the server, so the profile's keywords are only used when that filter is absent or not working:

| Board entry | Location filtering |
|---|---|
| No location facet (or not a Workday board) | `location_keywords` apply at both stages. |
| A location facet that works | Workday filters by place; `location_keywords` are skipped for that board. |
| The facet request fails or returns nothing | The board is fetched again without facets and `location_keywords` apply. |
| The facet key is not a filter on that site (Workday silently ignores unknown keys and returns everything) | The listing is kept, a warning names the key, and `location_keywords` apply. |
| `skip_location_keywords` set on the board | Overrides the automatic rule, except that a board that fell back to no facets always uses the keywords. |

### Data stores

**DynamoDB `JobsTable`** (provisioned, 5 RCU / 5 WCU). The partition key is `url_hash`, a hash of the posting's canonical URL (tracking parameters such as `utm_*` are stripped). A global secondary index `company-active-index` is keyed on `company` and `last_seen_at`.

Each row is metadata only, with no description stored:

| Attribute | Meaning |
|---|---|
| `url_hash`, `canonical_url` | identity of the posting |
| `company`, `title`, `location`, `workplace_type`, `employment_type`, `req_id`, `posted_date` | what Extract read |
| `evaluated_profiles` | profiles that have run this posting through extraction; Discover never repeats it |
| `matched_profiles` | profiles whose filters it passed, whether or not an alert was sent |
| `notified_profiles`, `last_notified_at` | profiles whose Discord alert was delivered |
| `first_seen_at`, `last_seen_at`, `content_hash` | bookkeeping |
| `is_active` | `true` when the row is created; set to `false` when extraction fails on its last attempt, so the posting is never retried |

**S3 config bucket** `job-scraper-config-<account-id>-<region>`: versioned, all public access blocked, and old versions expire after 30 days (the three newest are kept for rollback).

```
profiles/<profile_id>/config.json   search settings, webhook, flags
<boards file>                       any key you name in boards_file, e.g. profiles/<profile_id>/boards.json
boards.json                         default boards file when a profile names none
```

### Reliability

- **Retries.** A failed extraction is retried by SQS. On the last allowed receive, Extract marks the posting inactive so a permanently broken URL stops coming back. Extract stops its own HTTP work 10 s before the Lambda timeout so that bookkeeping always gets to run.
- **No double alerts.** Notify checks `notified_profiles` before posting, drops repeats inside a batch, and only marks a posting notified after Discord accepts it. If Discord fails, the messages return to the queue for another try.
- **Isolation.** Each board is fetched inside its own `try`: a failing board is logged and reported in Discover's response while the rest continue.
- **Backpressure.** Extract is capped at 4 concurrent runs and Notify at 2; DynamoDB batch reads back off when keys come back unprocessed.

## Repository structure

```
.
├── src/                        Lambda code, zip-packaged by SAM
│   ├── handlers.py             the four Lambda entry points and the Stage 1 / Stage 2 logic
│   ├── normalize.py            per-board listing fetchers (Greenhouse, Lever, Workday, Oracle, HTML/XML)
│   ├── extract.py              full-posting extraction (ATS APIs, then JSON-LD / visible text)
│   ├── filters.py              title, location and description keyword matching
│   ├── profiles.py             reads profile config and boards files from S3
│   ├── db.py                   DynamoDB store: dedupe, evaluations, notified flags, cleanup
│   ├── http_client.py          curl_cffi client with Chrome impersonation, backoff and deadlines
│   ├── utils.py                URL canonicalisation, date and age helpers, slug location parser
│   └── requirements.txt        runtime dependencies
├── tests/                      pytest suite (AWS is faked with moto)
├── template.yaml               SAM template: all AWS resources
├── .github/workflows/ci.yml    test, then deploy on every push to the `live` branch
├── Dockerfile                  builds src/ on the Lambda base image (only for the local compose setup)
├── docker-compose.yml          LocalStack plus the handlers in Lambda containers (experimental)
├── requirements-test.txt       test dependencies
└── pytest.ini                  puts src/ on the import path
```

## Configuration

A **profile** is a folder in the config bucket. Two JSON files describe it: `config.json` (what you want) and a boards file (where to look). Both are read fresh on every Discover run, so changes apply to the next run without a deploy.

`config.json` contains your Discord webhook, which is a secret. Keep your real files outside the repo, or under `examples/`, which is git-ignored.

### `profiles/<profile_id>/config.json`

```json
{
  "profile_name": "Me",
  "discord_webhook_url": "https://discord.com/api/webhooks/<id>/<token>",
  "boards_file": "profiles/me/boards.json",
  "active": true,
  "seed_mode": false,
  "max_age_days": 7,
  "title_keywords": [
    "software", "developer", "engineer", "data", "analyst",
    "python", "sql", "machine learning", "devops", "qa"
  ],
  "blacklist": [
    "senior", "sr", "lead", "principal", "staff", "manager",
    "director", "intern", "student", "co-op"
  ],
  "location_keywords": ["ontario", "toronto", "remote", "canada"],
  "desc_keywords": []
}
```

| Key | Default | Meaning |
|---|---|---|
| `discord_webhook_url` | none | Where this profile's alerts go. Without one, nothing is sent. |
| `profile_name` | the folder name | Label shown in each alert's footer. |
| `boards_file` | `boards.json` at the bucket root | S3 key of the boards file. It can live in any folder, so profiles can share one. |
| `active` | `true` | `false` pauses the profile. |
| `seed_mode` | `false` | Record postings without sending alerts. |
| `max_age_days` | no limit | Only postings up to this many days old (UTC days; exactly that age still counts). `0` or missing means no limit. |
| `title_keywords` | any title | At least one must appear in the title. |
| `blacklist` | none | Any of these in the title rejects the posting. |
| `location_keywords` | anywhere | At least one must appear in the location (see [the filters](#the-filters)). |
| `desc_keywords` | none | When set, at least one must appear in the description. The hits are listed in the alert. |

### Boards file

Boards are grouped by board type for readability; the fetcher is picked from each URL. Use the same layout for any boards file.

```json
{
  "workday": [
    {
      "name": "Acme Corp",
      "url": "https://acme.wd3.myworkdayjobs.com/acme_careers",
      "facets": { "locations": ["0123456789abcdef0123456789abcdef"] }
    },
    {
      "name": "Globex",
      "url": "https://globex.wd1.myworkdayjobs.com/globex_external",
      "search_text": "Toronto",
      "max_pages": 3
    }
  ],
  "successfactors": [
    {
      "name": "Initech",
      "url": "https://careers.initech.example/search/?q=&locationsearch=Toronto",
      "skip_location_keywords": true
    }
  ],
  "greenhouse": [
    { "name": "Hooli", "url": "https://job-boards.greenhouse.io/hooli" }
  ],
  "lever": [
    { "name": "Soylent", "url": "https://jobs.lever.co/soylent" }
  ],
  "oracle": []
}
```
> Note these aren't actual companies and these links won't lead to real sites

| Key | Applies to | Meaning |
|---|---|---|
| `name` | all | Required. Shown in the alert title. |
| `url` | all | Required. The board's career-site URL. For Workday it must not carry a `?query`. |
| `max_pages` | Workday | Pages of 20 postings to fetch, newest first (default 2, or `DEFAULT_MAX_PAGES`). Greenhouse and Lever return the whole board. |
| `facets` | Workday | Server-side filters, for example `{"locations": ["<id>"]}`. Key names differ per company (`locations`, `locationCountry`, `Location_Country`, ...). Apply a location filter on the career site and copy the parameter name and id from the URL it produces. |
| `search_text` | Workday | The site's free-text search. Use a separate entry for each term. |
| `skip_location_keywords` | all | Force `location_keywords` off (`true`) or on (`false`) for this board. Useful when the board's own URL already filters by place, as in the Initech entry above. |
| `proxy_url` | all | Send this board's requests through a proxy. |

The same company can appear more than once (for example once per `search_text`); each entry is fetched separately.

## Local setup

You need Python 3.12 or newer (the Lambdas run 3.14) and Git. No AWS account is needed to run the tests.

```bash
git clone https://github.com/Sid-26/job-alerts-pipeline.git
cd job-alerts-pipeline

python -m venv venv
source venv/bin/activate          # Windows PowerShell: .\venv\Scripts\Activate.ps1

pip install -r requirements-test.txt
python -m pytest -q
```

The tests fake DynamoDB, SQS and S3 with [moto](https://github.com/getmoto/moto), so they run offline and need no credentials.

### Try the pieces on their own

From the repo root, with the venv active, the matching rules and the board fetchers run without any AWS:

```python
import sys
sys.path.insert(0, "src")

from filters import matches_title, matches_location

matches_title("Junior Data Analyst", ["data", "analyst"], ["senior"])   # True
matches_title("Senior Data Analyst", ["data", "analyst"], ["senior"])   # False
matches_location("Toronto, ON", None, ["ontario", "remote"])            # True, via the ON rule
```

```python
from normalize import fetch_board_listings

listings = fetch_board_listings("https://job-boards.greenhouse.io/affirm", max_pages=1)
print(len(listings), listings[0])
# {'url': ..., 'title': ..., 'location': ..., 'workplace_type': None, 'posted_days_ago': ...}
```

This makes real requests to the board, so use it to check a new board entry before adding it to your boards file.

### Local containers (experimental)

`docker-compose.yml` starts LocalStack (DynamoDB, SQS, S3) plus the Discover, Extract and Notify handlers as Lambda containers on ports 9000 to 9002. It does not create the table, queues or bucket for you, so you have to create those in LocalStack yourself first. The SAM deployment does not use the `Dockerfile` or the compose file.

## Deploying to AWS

Deployment is automatic: every push to the `live` branch runs the tests and then deploys the SAM stack.

**You need:** an AWS account, an IAM user whose access key can create the stack's resources (CloudFormation, IAM roles, Lambda, DynamoDB, SQS, S3, EventBridge Scheduler, CloudWatch Logs), and a GitHub repository (a fork of this one). The workflow uses arm64 runners, which are free for public repositories.

1. **Add the AWS keys as GitHub secrets.** In your repository go to Settings > Secrets and variables > Actions and add `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`. They live only there, never in the code.

2. **Pick a region and stack name** if you do not want the defaults. Both are set at the top of [`.github/workflows/ci.yml`](.github/workflows/ci.yml) (`us-east-2` and `job-alerts-pipeline`).

3. **Deploy.**

   ```bash
   git push origin main:live
   ```

   Watch the run in the repository's Actions tab. When it finishes, the stack exists.

4. **Create a Discord webhook.** In your server: Server Settings > Integrations > Webhooks > New Webhook > Copy Webhook URL.

5. **Write your config.** Create `config.json` and a boards file from the samples above, with the webhook in `config.json`. Set `boards_file` to the S3 key you upload the boards file to.

6. **Upload them.** The bucket name is a stack output:

   ```bash
   REGION=us-east-2
   STACK=job-alerts-pipeline
   BUCKET=$(aws cloudformation describe-stacks --stack-name $STACK --region $REGION \
     --query "Stacks[0].Outputs[?OutputKey=='ConfigBucketName'].OutputValue" --output text)

   aws s3 cp config.json "s3://$BUCKET/profiles/me/config.json" --region $REGION
   aws s3 cp boards.json "s3://$BUCKET/profiles/me/boards.json" --region $REGION
   ```

7. **Run a seed pass first.** This records everything that is open right now without alerting, so you are not flooded with old postings. Invoke Discover asynchronously (a synchronous call outlives the CLI's connection):

   ```bash
   FN=$(aws cloudformation describe-stacks --stack-name $STACK --region $REGION \
     --query "Stacks[0].Outputs[?OutputKey=='DiscoverFunctionName'].OutputValue" --output text)

   aws lambda invoke --function-name "$FN" --region $REGION --invocation-type Event \
     --cli-binary-format raw-in-base64-out --payload '{"seed_mode": true}' out.json
   ```

   `"StatusCode": 202` means it started. Check the progress in the logs, and wait until the scrape queue is empty (available, in flight and delayed messages all 0). The queue is one of the stack's SQS queues, named `<stack>-ScrapeJobsQueue-<suffix>`.

   ```bash
   aws logs tail "/aws/lambda/$FN" --since 30m --region $REGION --format short
   ```

   On Windows with Git Bash, prefix that command with `MSYS_NO_PATHCONV=1` so the log group name is not rewritten as a file path.

8. **You are live.** The scheduler now runs Discover every 15 minutes by itself, and new postings arrive in Discord.

Changing the config later needs no deploy: edit the JSON and upload it again with `aws s3 cp`.

## Operating it

- **Add a board or a profile.** Upload the new files, then run a seed pass (step 7 above) so the postings already open are recorded instead of alerted.
- **Run a subset by hand.** Discover accepts overrides in its event, for example `{"companies": ["Acme Corp"], "max_pages": 1, "seed_mode": true}`.
- **Pause a profile.** Set `"active": false` in its `config.json` and upload it.
- **Read the logs.** Each function logs to `/aws/lambda/<function name>`. Warnings name boards that failed, facet keys a Workday site ignored, and pages that looked JavaScript-rendered.
- **Dead-letter queues.** Postings that fail all their retries end up in `ScrapeJobsDLQ`, and alerts that cannot be delivered end up in `DiscordNotifyDLQ`. A few in the scrape DLQ are normal (closed or blocked postings). The queue URLs are stack outputs.
- **Take it offline.** Disable the two schedules in the EventBridge Scheduler console and disable the GitHub workflow (a later push to `live` could switch the schedules back on). To delete everything, empty the config bucket in the console (it is versioned), then delete the CloudFormation stack; this also deletes the DynamoDB table, so a redeploy needs a seed pass first.

### Lambda settings

These environment variables are set in `template.yaml` or have defaults in the code.

| Variable | Where | Default | Meaning |
|---|---|---|---|
| `SQS_MAX_DELAY_SECONDS` | Discover | 300 deployed (90 if unset) | Upper bound of the random delay put on each scrape message. |
| `DEFAULT_MAX_PAGES` | Discover | 2 | Workday pages per board when the board names none. |
| `SCRAPE_MAX_RECEIVE_COUNT` | Extract | 3 | Must match the queue's `maxReceiveCount`: on that attempt a failure marks the posting inactive. |
| `DELETE_AFTER_DAYS` | Cleanup | 14 | Delete inactive rows first seen this long ago. |
| `CLEANUP_MAX_DELETES` | Cleanup | 500 | Cap per run, to stay within the table's write capacity. |
| `PROXY_URL` | any | unset | Route outgoing requests through a proxy. |

## Tests and CI/CD

The suite lives in `tests/` and covers the filters, the per-board fetchers, extraction, the DynamoDB store and the four handlers end to end, using moto in place of AWS.

```bash
python -m pytest -q
```

To run it exactly as CI does, inside the Lambda base image (Docker required):

```bash
docker run --rm -e PYTHONDONTWRITEBYTECODE=1 --entrypoint sh -v "$PWD":/work -w /work \
  public.ecr.aws/lambda/python:3.14 \
  -c "pip install --no-cache-dir -r requirements-test.txt && python -m pytest -q -p no:cacheprovider"
```

The workflow in [`.github/workflows/ci.yml`](.github/workflows/ci.yml) runs only on pushes to `live`:

1. **test:** the suite above on an arm64 runner, in the same image and architecture the Lambdas use.
2. **deploy** (only if the tests pass): `sam build --use-container`, then `sam deploy` with `--resolve-s3 --capabilities CAPABILITY_IAM`.

