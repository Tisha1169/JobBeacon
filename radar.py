#!/usr/bin/env python3
"""JobBeacon Phase 2: multi-source radar with Gemini AI matching.

Sources (enabled=true):
  Workday    — Deutsche Bank, Barclays, Morgan Stanley, Citi
  Greenhouse — Jane Street, Jump Trading, Optiver, IMC, Akuna, Flow Traders,
               Virtu, WorldQuant, AQR, Squarepoint, Maven, Five Rings,
               Point72, Tower Research, Stripe, Wise, Adyen, PhonePe,
               Groww, Databricks

Pipeline per job:
  fetch → dedup → freshness gate → Stage-1 hard filter → Gemini AI → alert
"""
import datetime
import hashlib
import json
import os
import re
import sys
import time
from pathlib import Path

import requests
import yaml

from matcher import should_alert

ROOT = Path(__file__).parent
STATE_FILE   = ROOT / "seen_jobs.json"
HEALTH_FILE  = ROOT / "health.json"
RUN_LOG_FILE = ROOT / "run_log.json"
AI_FAIL_FILE = ROOT / "ai_failures.json"   # jobs Gemini failed on — for review
COMPANIES_FILE = ROOT / "companies.yaml"

MAX_RUN_LOG_ENTRIES    = 500
FAILURE_COOLDOWN_SECS  = 3600      # 1 h between health-warning re-sends per company
FAILURE_THRESHOLD      = 2         # consecutive failures before warning
MAX_ENRICH_PER_RUN     = 60        # Workday detail calls per run

# Freshness gates — only alert on recently posted jobs
FRESHNESS_HOURS_GREENHOUSE = 12    # Greenhouse: alert only if posted ≤12 h ago
FRESHNESS_DAYS_WORKDAY     = 1     # Workday date-only: today only (no yesterday)

TELEGRAM_TOKEN   = os.environ.get("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "")


# ── Utilities ─────────────────────────────────────────────────────────────────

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
            print(f"WARNING: {path} corrupt, resetting", file=sys.stderr)
    return default

def save_json(path, data):
    path.write_text(json.dumps(data, indent=2, sort_keys=True))

def strip_html(html):
    text = re.sub(r"<[^>]+>", " ", html or "")
    return re.sub(r"\s+", " ", text).strip()

def http_get(url, **kw):
    last = None
    for attempt in range(3):
        try:
            r = requests.get(url, timeout=20, **kw)
            r.raise_for_status()
            return r
        except requests.RequestException as e:
            last = e
            if attempt < 2:
                time.sleep(2 ** (attempt + 1))
    raise last

def http_post(url, **kw):
    last = None
    for attempt in range(3):
        try:
            r = requests.post(url, timeout=20, **kw)
            r.raise_for_status()
            return r
        except requests.RequestException as e:
            last = e
            if attempt < 2:
                time.sleep(2 ** (attempt + 1))
    raise last

def stable_uid(company, ats, job_id):
    return f"{company}:{ats}:{job_id}"

def fallback_hash(company, title, location, url):
    raw = f"{company}|{title}|{location}|{url}"
    return hashlib.sha256(raw.encode()).hexdigest()[:16]

def normalize(job):
    if not job.get("job_id"):
        job["job_id"] = fallback_hash(
            job["company"], job.get("title",""), job.get("location",""), job.get("application_url","")
        )
    job["uid"] = stable_uid(job["company"], job["ats"], job["job_id"])
    for f in ["description","employment_type","department","remote_status",
              "requirements","posted_date","created_at","posted_date_relative"]:
        job.setdefault(f, "")
    return job


# ── Freshness gate ────────────────────────────────────────────────────────────

def is_fresh(job):
    """True only if job was posted within the configured freshness window.

    Greenhouse — exact seconds (created_at ISO timestamp). Gate = 6 h.
    Workday    — ISO date only (posted_date) or relative string. Gate = 2 days.
    No date    — allow through (will be gated again after Workday enrichment).
    """
    now = datetime.datetime.now(datetime.timezone.utc)

    # Greenhouse: exact timestamp
    raw = job.get("created_at", "")
    if raw:
        try:
            created = datetime.datetime.fromisoformat(raw.replace("Z", "+00:00"))
            return (now - created).total_seconds() / 3600 <= FRESHNESS_HOURS_GREENHOUSE
        except ValueError:
            pass

    # Workday: real ISO date from detail enrichment
    pd = job.get("posted_date", "")
    if pd and len(pd) >= 10:
        try:
            age_days = (now.date() - datetime.date.fromisoformat(pd[:10])).days
            return age_days < FRESHNESS_DAYS_WORKDAY   # strict: today only when DAYS=1
        except ValueError:
            pass

    # Workday: relative string from list endpoint (before enrichment)
    rel = (job.get("posted_date_relative") or "").lower()
    if rel:
        if any(x in rel for x in ["today", "just now", "1 minute", "2 minute",
                                   "3 minute", "4 minute", "5 minute"]):
            return True
        # "yesterday", "1 day ago", "2 days ago", "weeks ago", "months ago" → all stale
        if any(x in rel for x in ["yesterday", "day", "week", "month"]):
            return False

    return True   # no date signal → allow through


# ── Workday radar ─────────────────────────────────────────────────────────────

class WorkdayRadar:
    """Generic for any Workday tenant. Confirmed: DB, Barclays, Morgan Stanley, Citi."""
    MAX_PAGES = 10   # ~200 most-recent postings

    def __init__(self, company, cfg):
        self.company = company
        self.tenant  = cfg["tenant"]
        self.site    = cfg["site"]
        self.host    = cfg["host"]

    def list_jobs(self):
        url = f"https://{self.host}/wday/cxs/{self.tenant}/{self.site}/jobs"
        jobs, offset = [], 0
        for _ in range(self.MAX_PAGES):
            data = http_post(
                url,
                json={"appliedFacets": {}, "limit": 20, "offset": offset, "searchText": ""},
                headers={"Content-Type": "application/json"},
            ).json()
            postings = data.get("jobPostings", [])
            if not postings:
                break
            for p in postings:
                job_id = (p.get("bulletFields") or [None])[0]
                jobs.append({
                    "company": self.company,
                    "ats": "workday",
                    "job_id": job_id,
                    "title": p.get("title", ""),
                    "location": p.get("locationsText", ""),
                    "posted_date_relative": p.get("postedOn", ""),
                    "_external_path": p.get("externalPath", ""),
                    # Correct URL format: host / site / job / ...
                    "application_url": (
                        f"https://{self.host}/{self.site}{p.get('externalPath','')}"
                    ),
                    "source": "workday_api",
                })
            offset += 20
            if offset >= data.get("total", 0):
                break
        return jobs

    def enrich(self, job):
        """Fetch detail for description + real posting date (date only, no time)."""
        url = (
            f"https://{self.host}/wday/cxs/{self.tenant}/{self.site}"
            f"{job['_external_path']}"
        )
        try:
            info = http_get(url).json().get("jobPostingInfo", {})
        except requests.RequestException as e:
            print(f"WARN enrich {self.company} {job['job_id']}: {e}", file=sys.stderr)
            return job
        job["description"]    = strip_html(info.get("jobDescription", ""))[:3000]
        job["employment_type"] = info.get("timeType", "")
        job["posted_date"]     = info.get("startDate", "")   # ISO date, no time-of-day
        return job


# ── Greenhouse radar ──────────────────────────────────────────────────────────

class GreenhouseRadar:
    """Public Greenhouse Boards API — no auth. created_at timestamp gives exact latency."""
    BASE = "https://boards-api.greenhouse.io/v1/boards"

    def __init__(self, company, cfg):
        self.company = company
        self.board   = cfg["board"]

    def list_jobs(self):
        data  = http_get(f"{self.BASE}/{self.board}/jobs?content=true").json()
        jobs  = []
        for j in data.get("jobs", []):
            dept    = (j.get("departments") or [{}])[0].get("name", "")
            offices = [o.get("name", "") for o in j.get("offices", []) if o.get("name")]
            location = "; ".join(offices)
            created  = j.get("updated_at") or j.get("created_at") or ""
            jobs.append({
                "company": self.company,
                "ats": "greenhouse",
                "job_id": str(j["id"]),
                "title": j.get("title", ""),
                "location": location,
                "department": dept,
                "created_at": created,
                "posted_date": created[:10] if created else "",
                "description": strip_html(j.get("content", ""))[:3000],
                "application_url": j.get("absolute_url", ""),
                "source": "greenhouse_api",
            })
        return jobs

    def enrich(self, job):
        return job   # Greenhouse already returns full content in list call


# ── Registry ──────────────────────────────────────────────────────────────────

ATS_RADARS = {
    "workday":    WorkdayRadar,
    "greenhouse": GreenhouseRadar,
}


# ── Telegram ──────────────────────────────────────────────────────────────────

def send_telegram(text):
    """Send message. Returns True on delivery. Never logs token value."""
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        print(f"[DRY RUN]\n{text}\n")
        return False
    url = "https://api.telegram.org/bot" + TELEGRAM_TOKEN + "/sendMessage"
    for attempt in range(3):
        try:
            r = requests.post(
                url,
                json={"chat_id": TELEGRAM_CHAT_ID, "text": text, "parse_mode": ""},
                timeout=10,
            )
            if r.status_code == 200:
                return True
            print(f"Telegram HTTP {r.status_code} (attempt {attempt+1})", file=sys.stderr)
        except requests.RequestException as e:
            print(f"Telegram error (attempt {attempt+1}): {type(e).__name__}", file=sys.stderr)
        time.sleep(2)
    return False


def format_alert(job, match, detected_at):
    priority  = match.get("priority", "MATCH")
    score     = match.get("score", "?")
    stage     = match.get("stage", 1)
    reason    = match.get("reason", "")
    missing   = match.get("missing_requirements") or []
    role_cat  = match.get("role_category", "")
    auth_flag = match.get("work_auth_flag", "none")

    # Header
    if priority == "URGENT":
        header = "🔥🔥 URGENT — APPLY NOW"
    elif priority == "HIGH":
        header = "🔥 NEW JOB — HIGH MATCH"
    else:
        header = "👀 NEW JOB — REVIEW"

    # Match line
    if stage == 2:
        match_line = f"Match: {score}/100 (Gemini AI)"
    else:
        match_line = f"Match: {score}/100 (keyword filter — AI unavailable)"

    # Latency line
    latency_line = ""
    if job.get("created_at"):
        try:
            created  = datetime.datetime.fromisoformat(job["created_at"].replace("Z", "+00:00"))
            detected = datetime.datetime.fromisoformat(detected_at)
            lag_secs = int((detected - created).total_seconds())
            lag_str  = f"{lag_secs}s" if lag_secs < 3600 else f"{lag_secs//3600}h {(lag_secs%3600)//60}m"
            latency_line = f"Latency: {lag_str} from posting to detection"
        except Exception:
            pass
    elif job.get("posted_date"):
        latency_line = "Latency: Workday date-only — exact seconds unavailable"

    # Work-auth note
    auth_note = ""
    if auth_flag == "sponsorship_needed":
        auth_note = "⚠️ Work auth: sponsorship likely required — verify"
    elif auth_flag == "check_required":
        auth_note = "🔎 Work auth: verify eligibility before applying"

    # Build "Why it matches" bullets from reason
    why_lines = ""
    if reason:
        bullets = [s.strip() for s in reason.replace(".", ".\n").split("\n") if s.strip()][:3]
        why_lines = "Why it matches:\n" + "\n".join(f"• {b}" for b in bullets)

    missing_lines = ""
    if missing:
        missing_lines = "Missing requirements:\n" + "\n".join(f"• {m}" for m in missing[:3])

    parts = [
        header,
        f"Company:  {job['company']}",
        f"Role:     {job['title']}",
        f"Location: {job['location']}",
        f"Detected: {detected_at[:19].replace('T',' ')} UTC",
        f"Posted:   {job.get('posted_date') or job.get('posted_date_relative','?')}",
        match_line,
    ]
    if role_cat:
        parts.append(f"Category: {role_cat}")
    if latency_line:
        parts.append(latency_line)
    if why_lines:
        parts.append("")
        parts.append(why_lines)
    if missing_lines:
        parts.append("")
        parts.append(missing_lines)
    if auth_note:
        parts.append("")
        parts.append(auth_note)
    parts.append("")
    parts.append(f"▶ APPLY: {job['application_url']}")

    return "\n".join(parts)


def format_health_warning(company, last_ok, error):
    return (
        f"⚠️ JOBBEACON WARNING\n"
        f"Company: {company}\n"
        f"Last OK: {last_ok or 'never'}\n"
        f"Error: {error}\n"
        f"Action: ATS endpoint may have changed — check manually."
    )


# ── Health tracking ───────────────────────────────────────────────────────────

def update_health(health, company, success, error_msg=None):
    e = health.setdefault(company, {
        "last_success": None, "last_error": None,
        "consecutive_failures": 0, "last_warning_sent": None,
    })
    if success:
        e["last_success"] = now_iso()
        e["consecutive_failures"] = 0
        e["last_error"] = None
        return
    e["last_error"] = (error_msg or "")[:400]
    e["consecutive_failures"] = e.get("consecutive_failures", 0) + 1
    if e["consecutive_failures"] < FAILURE_THRESHOLD:
        return
    last_warned = e.get("last_warning_sent")
    if last_warned:
        elapsed = now_epoch() - datetime.datetime.fromisoformat(last_warned).timestamp()
        if elapsed < FAILURE_COOLDOWN_SECS:
            return
    sent = send_telegram(format_health_warning(company, e["last_success"], e["last_error"]))
    if sent:
        e["last_warning_sent"] = now_iso()


def append_run_log(run_log, entry):
    run_log.append(entry)
    if len(run_log) > MAX_RUN_LOG_ENTRIES:
        del run_log[:len(run_log) - MAX_RUN_LOG_ENTRIES]


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    run_start_epoch = now_epoch()
    run_start_iso   = now_iso()

    companies   = load_yaml(COMPANIES_FILE)["companies"]
    state       = load_json(STATE_FILE, {})
    health      = load_json(HEALTH_FILE, {})
    run_log     = load_json(RUN_LOG_FILE, [])
    ai_failures = load_json(AI_FAIL_FILE, [])

    new_alerts   = 0
    enrich_used  = 0
    per_company  = {}
    using_ai     = bool(os.environ.get("GEMINI_API_KEY"))

    for entry in companies:
        if not entry.get("enabled", True):
            continue
        company  = entry["company"]
        ats      = entry["ats"]
        radar_cls = ATS_RADARS.get(ats)
        if not radar_cls:
            print(f"SKIP {company}: no radar for '{ats}'", file=sys.stderr)
            continue

        radar = radar_cls(company, entry["config"])
        t0 = now_epoch()
        try:
            jobs = radar.list_jobs()
            update_health(health, company, success=True)
        except requests.RequestException as e:
            print(f"ERROR {company}: {e}", file=sys.stderr)
            update_health(health, company, success=False, error_msg=str(e))
            continue

        fetched = len(jobs)
        alerted_this = 0

        for job in jobs:
            job = normalize(job)

            # 1. Dedup
            if job["uid"] in state:
                continue

            # 2. Freshness gate (pre-enrichment — uses relative string for Workday)
            if not is_fresh(job):
                state[job["uid"]] = {"seen_at": run_start_iso, "alerted": False,
                                     "reason": "stale"}
                continue

            # 3. Stage-1 hard filter (before Workday enrichment — saves HTTP calls)
            alert_bool, match = should_alert(job)
            if not alert_bool:
                state[job["uid"]] = {"seen_at": run_start_iso, "alerted": False,
                                     "reason": match.get("reason", "")}
                continue

            # 4. Enrich with full description (Workday only; Greenhouse has it already)
            if ats == "workday" and not job.get("description"):
                if enrich_used < MAX_ENRICH_PER_RUN:
                    job = radar.enrich(job)
                    enrich_used += 1
                    # Re-check freshness with real posted_date now available
                    if not is_fresh(job):
                        state[job["uid"]] = {"seen_at": run_start_iso, "alerted": False,
                                             "reason": "stale after enrichment"}
                        continue
                    # Re-run matcher with description
                    alert_bool, match = should_alert(job)
                    if not alert_bool:
                        state[job["uid"]] = {"seen_at": run_start_iso, "alerted": False,
                                             "reason": match.get("reason", "")}
                        continue
                else:
                    print(f"NOTE: enrich cap hit; alerting {job['uid']} description-free", file=sys.stderr)

            # 5. Alert if score >= REVIEW threshold (>=70 by default)
            detected_at = now_iso()
            priority = match.get("priority", "REVIEW")

            # Only Telegram for HIGH or URGENT; store REVIEW silently
            if priority in ("URGENT", "HIGH"):
                sent = send_telegram(format_alert(job, match, detected_at))
            else:
                sent = False
                print(f"REVIEW (score {match.get('score','?')}) {job['title']} @ {company} — stored, not alerted")

            # Track AI failures for later review
            if match.get("stage") == 2 and match.get("score") is None:
                ai_failures.append({
                    "uid": job["uid"], "company": company, "title": job.get("title"),
                    "failed_at": run_start_iso,
                })

            state[job["uid"]] = {
                "seen_at":      run_start_iso,
                "detected_at":  detected_at,
                "alerted":      sent,
                "priority":     priority,
                "score":        match.get("score"),
                "stage":        match.get("stage"),
                "posted_date":  job.get("posted_date", ""),
                "ai_started_at":  match.get("ai_started_at"),
                "ai_completed_at": match.get("ai_completed_at"),
            }
            if sent:
                new_alerts   += 1
                alerted_this += 1

        per_company[company] = {
            "fetch_seconds": round(now_epoch() - t0, 2),
            "jobs_fetched":  fetched,
            "new_alerts":    alerted_this,
        }

    # Trim AI failure log
    if len(ai_failures) > 200:
        ai_failures = ai_failures[-200:]

    save_json(STATE_FILE, state)
    save_json(HEALTH_FILE, health)
    save_json(AI_FAIL_FILE, ai_failures)

    run_end = now_epoch()
    append_run_log(run_log, {
        "run_started_at":     run_start_iso,
        "run_duration_secs":  round(run_end - run_start_epoch, 2),
        "github_run_id":      os.environ.get("GITHUB_RUN_ID"),
        "trigger":            os.environ.get("GITHUB_EVENT_NAME"),
        "ai_active":          using_ai,
        "enrich_calls_used":  enrich_used,
        "per_company":        per_company,
        "new_alerts":         new_alerts,
        "total_tracked":      len(state),
    })
    save_json(RUN_LOG_FILE, run_log)

    print(
        f"Done. alerts={new_alerts} | tracked={len(state)} | "
        f"enrich={enrich_used} | AI={'gemini' if using_ai else 'stage1_only'} | "
        f"{round(run_end - run_start_epoch, 1)}s"
    )


if __name__ == "__main__":
    main()
