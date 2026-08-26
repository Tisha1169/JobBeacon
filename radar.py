#!/usr/bin/env python3
"""JobBeacon Phase 1: poll ATS sources, filter, dedupe, alert via Telegram.

Design notes:
- Adding a Workday company requires ONLY a companies.yaml entry, not new code
  (see WorkdayRadar). Deutsche Bank and Barclays both run through it today.
- Job-detail enrichment (description, exact posting date) is fetched ONLY for
  jobs that already pass the cheap title filter, to avoid one extra HTTP call
  per job when most jobs get discarded anyway.
- Workday's list endpoint only gives a relative string ("Posted Yesterday").
  Its detail endpoint gives a real ISO `startDate` (date only, no time-of-day)
  -- that's the best posting-time precision this source exposes. Exact
  seconds-level latency cannot be computed from Workday; only bounded by our
  scan interval. This is called out explicitly wherever latency is reported.
"""
import json
import os
import re
import sys
import time
import hashlib
import datetime
from pathlib import Path

import requests
import yaml

ROOT = Path(__file__).parent
STATE_FILE = ROOT / "seen_jobs.json"
HEALTH_FILE = ROOT / "health.json"
RUN_LOG_FILE = ROOT / "run_log.json"
COMPANIES_FILE = ROOT / "companies.yaml"
KEYWORDS_FILE = ROOT / "keywords.yaml"

MAX_RUN_LOG_ENTRIES = 500
FAILURE_ALERT_COOLDOWN_SECONDS = 60 * 60  # don't re-warn about the same company more than once/hour
FAILURE_THRESHOLD_CONSECUTIVE = 2          # only warn after 2 back-to-back failures (skip transient blips)
MAX_ENRICH_CALLS_PER_RUN = 30              # steady-state new-job volume is small; this only guards
                                            # against a cold start / lost-state backlog blowing the
                                            # runtime and API-call budget in one run

TELEGRAM_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID")


def now_iso():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def now_epoch():
    return time.time()


def load_yaml(path):
    with open(path) as f:
        return yaml.safe_load(f)


def load_json(path, default):
    if path.exists():
        try:
            return json.loads(path.read_text())
        except json.JSONDecodeError:
            print(f"WARNING: {path} is corrupt, starting fresh", file=sys.stderr)
    return default


def save_json(path, data):
    path.write_text(json.dumps(data, indent=2, sort_keys=True))


def strip_html(html):
    text = re.sub(r"<[^>]+>", " ", html or "")
    return re.sub(r"\s+", " ", text).strip()


def http_request_with_retry(method, url, max_attempts=3, **kwargs):
    """Never let a single flaky request kill the whole scan run."""
    last_exc = None
    for attempt in range(1, max_attempts + 1):
        try:
            resp = requests.request(method, url, timeout=20, **kwargs)
            resp.raise_for_status()
            return resp
        except requests.RequestException as e:
            last_exc = e
            if attempt < max_attempts:
                time.sleep(2 ** attempt)  # 2s, 4s
    raise last_exc


def stable_id(company, ats, job_id):
    return f"{company}:{ats}:{job_id}"


def compute_fallback_hash(company, title, location, application_url):
    raw = f"{company}|{title}|{location}|{application_url}"
    return hashlib.sha256(raw.encode()).hexdigest()[:16]


class WorkdayRadar:
    """Generic radar for any Workday CXS-backed career site.

    Every Workday tenant exposes the identical undocumented-but-public
    endpoint shape: POST {host}/wday/cxs/{tenant}/{site}/jobs for search,
    GET  {host}/wday/cxs/{tenant}/{site}{externalPath} for one job's detail.
    Confirmed working against both Deutsche Bank and Barclays.
    """

    MAX_PAGES = 10  # cap ~200 most-recent postings per scan; plenty for a 10-min poll cycle

    def __init__(self, company_name, cfg):
        self.company_name = company_name
        self.tenant = cfg["tenant"]
        self.site = cfg["site"]
        self.host = cfg["host"]
        self.search_text = cfg.get("search_text", "")

    def list_jobs(self):
        url = f"https://{self.host}/wday/cxs/{self.tenant}/{self.site}/jobs"
        jobs = []
        offset = 0
        limit = 20
        for _ in range(self.MAX_PAGES):
            resp = http_request_with_retry(
                "POST", url,
                json={"appliedFacets": {}, "limit": limit, "offset": offset, "searchText": self.search_text},
                headers={"Content-Type": "application/json"},
            )
            data = resp.json()
            postings = data.get("jobPostings", [])
            if not postings:
                break
            for p in postings:
                job_id = (p.get("bulletFields") or [None])[0]
                jobs.append({
                    "company": self.company_name,
                    "ats": "workday",
                    "job_id": job_id,
                    "title": p.get("title", ""),
                    "location": p.get("locationsText", ""),
                    "posted_date_relative": p.get("postedOn", ""),
                    "external_path": p.get("externalPath", ""),
                    "application_url": f"https://{self.host}{p.get('externalPath', '')}",
                    "source": "direct_api",
                })
            offset += limit
            if offset >= data.get("total", 0):
                break
        return jobs

    def enrich(self, job):
        """Fetch job detail. Only call this for jobs that already passed the
        cheap filter -- it's one extra HTTP request per job."""
        url = f"https://{self.host}/wday/cxs/{self.tenant}/{self.site}{job['external_path']}"
        try:
            resp = http_request_with_retry("GET", url)
        except requests.RequestException as e:
            print(f"WARN: enrich failed for {job['company']} {job['job_id']}: {e}", file=sys.stderr)
            return job
        info = resp.json().get("jobPostingInfo", {})
        job["description"] = strip_html(info.get("jobDescription", ""))[:2000]
        job["employment_type"] = info.get("timeType", "")
        job["posted_date"] = info.get("startDate", "")  # real ISO date; no time-of-day available
        job["department"] = ""  # not exposed by Workday CXS
        job["remote_status"] = ""  # not reliably exposed; leave for AI/manual inference in Phase 2
        job["requirements"] = ""  # Workday doesn't separate requirements from description
        return job


ATS_RADARS = {
    "workday": WorkdayRadar,
}


def normalize(job):
    if not job.get("job_id"):
        job["job_id"] = compute_fallback_hash(job["company"], job["title"], job["location"], job["application_url"])
    job["uid"] = stable_id(job["company"], job["ats"], job["job_id"])
    job.setdefault("posted_date", "")
    job.setdefault("description", "")
    job.setdefault("employment_type", "")
    job.setdefault("department", "")
    job.setdefault("remote_status", "")
    job.setdefault("requirements", "")
    return job


def title_matches(title, keywords):
    t = title.lower()
    return any(k.lower() in t for k in keywords)


def send_telegram(text):
    """Returns True on confirmed delivery, False otherwise. Never logs the token."""
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        print("[DRY RUN — no Telegram creds set] Would send:\n" + text)
        return False
    url = "https://api.telegram.org/bot" + TELEGRAM_TOKEN + "/sendMessage"
    for attempt in range(3):
        try:
            r = requests.post(url, json={"chat_id": TELEGRAM_CHAT_ID, "text": text}, timeout=10)
            if r.status_code == 200:
                return True
            print(f"Telegram send failed (attempt {attempt+1}): HTTP {r.status_code}", file=sys.stderr)
        except requests.RequestException as e:
            print(f"Telegram send error (attempt {attempt+1}): {type(e).__name__}", file=sys.stderr)
        time.sleep(2)
    print("Telegram send permanently failed after 3 attempts", file=sys.stderr)
    return False


def format_job_alert(job, detected_at_iso):
    return (
        "🔥 NEW JOB\n"
        f"Company: {job['company']}\n"
        f"Role: {job['title']}\n"
        f"Location: {job['location']}\n"
        f"Posted: {job.get('posted_date') or job.get('posted_date_relative', 'unknown')}\n"
        f"Detected: {detected_at_iso}\n"
        f"Source: {job['ats']}\n"
        f"Application URL: {job['application_url']}"
    )


def format_health_warning(company, last_success, error, next_action):
    return (
        "⚠️ JOBBEACON WARNING\n"
        "Radar failure detected.\n"
        f"Company: {company}\n"
        f"Last successful scan: {last_success or 'never'}\n"
        f"Error: {error}\n"
        f"Next action: {next_action}"
    )


def update_health_and_maybe_alert(health, company, success, error_msg=None):
    entry = health.setdefault(company, {
        "last_success": None,
        "last_error": None,
        "consecutive_failures": 0,
        "last_warning_sent": None,
    })
    if success:
        entry["last_success"] = now_iso()
        entry["consecutive_failures"] = 0
        entry["last_error"] = None
        return
    entry["last_error"] = error_msg
    entry["consecutive_failures"] += 1
    if entry["consecutive_failures"] < FAILURE_THRESHOLD_CONSECUTIVE:
        return
    last_warned = entry.get("last_warning_sent")
    if last_warned:
        elapsed = now_epoch() - datetime.datetime.fromisoformat(last_warned).timestamp()
        if elapsed < FAILURE_ALERT_COOLDOWN_SECONDS:
            return  # cooldown active, don't spam
    sent = send_telegram(format_health_warning(
        company, entry["last_success"], error_msg,
        "Check the ATS endpoint manually; the career site layout or API may have changed.",
    ))
    if sent:
        entry["last_warning_sent"] = now_iso()


def append_run_log(run_log, entry):
    run_log.append(entry)
    if len(run_log) > MAX_RUN_LOG_ENTRIES:
        del run_log[: len(run_log) - MAX_RUN_LOG_ENTRIES]


def main():
    run_started_epoch = now_epoch()
    run_started_iso = now_iso()

    companies = load_yaml(COMPANIES_FILE)["companies"]
    keywords = load_yaml(KEYWORDS_FILE)["title_keywords"]
    state = load_json(STATE_FILE, {})
    health = load_json(HEALTH_FILE, {})
    run_log = load_json(RUN_LOG_FILE, [])

    new_alerts = 0
    per_company_timing = {}
    enrich_calls_used = 0

    for entry in companies:
        if not entry.get("enabled", True):
            continue
        company = entry["company"]
        ats = entry["ats"]
        radar_cls = ATS_RADARS.get(ats)
        if not radar_cls:
            print(f"SKIP {company}: no radar implemented for ats '{ats}'", file=sys.stderr)
            continue

        radar = radar_cls(company, entry["config"])
        fetch_start = now_epoch()
        try:
            jobs = radar.list_jobs()
            update_health_and_maybe_alert(health, company, success=True)
        except requests.RequestException as e:
            print(f"ERROR fetching {company}: {e}", file=sys.stderr)
            update_health_and_maybe_alert(health, company, success=False, error_msg=str(e)[:300])
            continue
        fetch_duration = now_epoch() - fetch_start
        per_company_timing[company] = {"fetch_seconds": round(fetch_duration, 2), "jobs_seen": len(jobs)}

        for job in jobs:
            job = normalize(job)
            if job["uid"] in state:
                continue
            if not title_matches(job["title"], keywords):
                state[job["uid"]] = {"seen_at": run_started_iso, "alerted": False}
                continue

            if enrich_calls_used < MAX_ENRICH_CALLS_PER_RUN:
                job = radar.enrich(job)
                enrich_calls_used += 1
            else:
                print(f"NOTE: enrichment cap ({MAX_ENRICH_CALLS_PER_RUN}) hit this run; "
                      f"alerting {job['uid']} with list-view fields only", file=sys.stderr)
            detected_at_iso = now_iso()
            alerted = send_telegram(format_job_alert(job, detected_at_iso))
            state[job["uid"]] = {
                "seen_at": run_started_iso,
                "alerted": alerted,
                "detected_at": detected_at_iso,
                "posted_date": job.get("posted_date", ""),
                "posted_date_relative": job.get("posted_date_relative", ""),
                "latency_note": (
                    "Workday exposes only a posting DATE, not a timestamp. "
                    "True seconds-level latency is not measurable from this source; "
                    "detection is only bounded by the scan interval."
                ),
            }
            if alerted:
                new_alerts += 1

    save_json(STATE_FILE, state)
    save_json(HEALTH_FILE, health)

    run_finished_epoch = now_epoch()
    append_run_log(run_log, {
        "run_started_at": run_started_iso,
        "run_duration_seconds": round(run_finished_epoch - run_started_epoch, 2),
        "github_run_id": os.environ.get("GITHUB_RUN_ID"),
        "trigger": os.environ.get("GITHUB_EVENT_NAME"),
        "per_company": per_company_timing,
        "new_alerts": new_alerts,
        "total_jobs_tracked": len(state),
    })
    save_json(RUN_LOG_FILE, run_log)

    print(f"Scan complete. {new_alerts} new alerts sent. {len(state)} total jobs tracked. "
          f"Run took {round(run_finished_epoch - run_started_epoch, 2)}s.")


if __name__ == "__main__":
    main()
