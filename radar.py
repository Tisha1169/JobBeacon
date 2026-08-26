#!/usr/bin/env python3
"""Job Radar Phase 1: poll ATS sources, filter, dedupe, alert via Telegram."""
import json
import os
import sys
import time
import hashlib
from pathlib import Path

import requests
import yaml

ROOT = Path(__file__).parent
STATE_FILE = ROOT / "seen_jobs.json"
COMPANIES_FILE = ROOT / "companies.yaml"
KEYWORDS_FILE = ROOT / "keywords.yaml"

TELEGRAM_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID")


def load_yaml(path):
    with open(path) as f:
        return yaml.safe_load(f)


def load_state():
    if STATE_FILE.exists():
        return json.loads(STATE_FILE.read_text())
    return {}


def save_state(state):
    STATE_FILE.write_text(json.dumps(state, indent=2, sort_keys=True))


def stable_id(company, ats, job_id):
    if job_id:
        return f"{company}:{ats}:{job_id}"
    return f"{company}:{ats}:hash"


def fetch_workday(cfg):
    """POST to the Workday CXS jobs endpoint. Same shape across all Workday tenants."""
    url = f"https://{cfg['host']}/wday/cxs/{cfg['tenant']}/{cfg['site']}/jobs"
    jobs = []
    offset = 0
    limit = 20
    max_pages = 10  # cap: ~200 most-recent postings per scan, enough for a 5-min poll cycle
    for _ in range(max_pages):
        resp = requests.post(
            url,
            json={"appliedFacets": {}, "limit": limit, "offset": offset, "searchText": cfg.get("search_text", "")},
            headers={"Content-Type": "application/json"},
            timeout=20,
        )
        resp.raise_for_status()
        data = resp.json()
        postings = data.get("jobPostings", [])
        if not postings:
            break
        for p in postings:
            job_id = (p.get("bulletFields") or [None])[0]
            jobs.append({
                "company": cfg["name"],
                "ats": "workday",
                "job_id": job_id,
                "title": p.get("title", ""),
                "location": p.get("locationsText", ""),
                "posting_date": p.get("postedOn", ""),
                "application_url": f"https://{cfg['host']}{p.get('externalPath', '')}",
                "source": "direct_api",
            })
        offset += limit
        if offset >= data.get("total", 0):
            break
    return jobs


FETCHERS = {
    "workday": fetch_workday,
}


def normalize_and_hash(job):
    if not job.get("job_id"):
        raw = f"{job['company']}|{job['title']}|{job['location']}|{job['application_url']}"
        job["job_id"] = hashlib.sha256(raw.encode()).hexdigest()[:16]
    job["uid"] = stable_id(job["company"], job["ats"], job["job_id"])
    return job


def title_matches(title, keywords):
    t = title.lower()
    return any(k.lower() in t for k in keywords)


def send_telegram(job):
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        print(f"[DRY RUN — no Telegram creds] Would alert: {job['title']} @ {job['company']}")
        return
    text = (
        f"🔔 NEW JOB\n"
        f"Company: {job['company']}\n"
        f"Role: {job['title']}\n"
        f"Location: {job['location']}\n"
        f"Posted: {job['posting_date']}\n"
        f"ATS: {job['ats']}\n"
        f"Apply: {job['application_url']}"
    )
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    for attempt in range(3):
        try:
            r = requests.post(url, json={"chat_id": TELEGRAM_CHAT_ID, "text": text}, timeout=10)
            if r.status_code == 200:
                return
            print(f"Telegram send failed (attempt {attempt+1}): {r.status_code} {r.text}", file=sys.stderr)
        except requests.RequestException as e:
            print(f"Telegram send error (attempt {attempt+1}): {e}", file=sys.stderr)
        time.sleep(2)
    print(f"Telegram send permanently failed for job {job['uid']}", file=sys.stderr)


def main():
    companies = load_yaml(COMPANIES_FILE)["companies"]
    keywords = load_yaml(KEYWORDS_FILE)["title_keywords"]
    state = load_state()

    new_count = 0
    for cfg in companies:
        fetcher = FETCHERS.get(cfg["type"])
        if not fetcher:
            print(f"SKIP {cfg['name']}: no fetcher for type '{cfg['type']}'", file=sys.stderr)
            continue
        try:
            jobs = fetcher(cfg)
        except requests.RequestException as e:
            print(f"ERROR fetching {cfg['name']}: {e}", file=sys.stderr)
            continue

        for job in jobs:
            job = normalize_and_hash(job)
            if job["uid"] in state:
                continue
            if not title_matches(job["title"], keywords):
                state[job["uid"]] = {"seen": True, "alerted": False}
                continue
            send_telegram(job)
            state[job["uid"]] = {"seen": True, "alerted": True}
            new_count += 1

    save_state(state)
    print(f"Scan complete. {new_count} new alerts sent. {len(state)} total jobs tracked.")


if __name__ == "__main__":
    main()
