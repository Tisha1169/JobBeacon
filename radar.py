#!/usr/bin/env python3
"""JobBeacon Phase 2: multi-source radar with Gemini AI matching.

Sources (enabled=true in companies.yaml):
  Workday    — Deutsche Bank, Barclays, Morgan Stanley, Citi
  Greenhouse — Jane Street, Jump Trading, Optiver, IMC, Akuna, Flow Traders,
               Virtu, WorldQuant, AQR, Squarepoint, Maven, Five Rings,
               Point72, Tower Research, Stripe, Wise, Adyen, PhonePe,
               Groww, Databricks

Pipeline per job:
  fetch → dedup (SQLite) → freshness gate → Stage-1 filter → Gemini AI → alert
"""
import datetime
import hashlib
import os
import re
import sys
import time
from pathlib import Path

import requests
import yaml

import db
from matcher import should_alert

ROOT = Path(__file__).parent
COMPANIES_FILE = ROOT / "companies.yaml"

MAX_RUN_LOG_ENTRIES    = 500
FAILURE_COOLDOWN_SECS  = 3600      # 1 h between health-warning re-sends per company
FAILURE_THRESHOLD      = 2         # consecutive failures before warning
MAX_ENRICH_PER_RUN     = 60        # Workday detail calls per run

FRESHNESS_HOURS_GREENHOUSE = 12
FRESHNESS_DAYS_WORKDAY     = 1

TELEGRAM_TOKEN   = os.environ.get("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "")


# ── Utilities ──────────────────────────────────────────────────────────────────

def now_iso():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()

def now_epoch():
    return time.time()

def load_yaml(path):
    with open(path) as f:
        return yaml.safe_load(f)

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


# ── Freshness gate ─────────────────────────────────────────────────────────────

def is_fresh(job):
    """True only if job was posted within the configured freshness window."""
    now = datetime.datetime.now(datetime.timezone.utc)

    raw = job.get("created_at", "")
    if raw:
        try:
            created = datetime.datetime.fromisoformat(raw.replace("Z", "+00:00"))
            return (now - created).total_seconds() / 3600 <= FRESHNESS_HOURS_GREENHOUSE
        except ValueError:
            pass

    pd = job.get("posted_date", "")
    if pd and len(pd) >= 10:
        try:
            age_days = (now.date() - datetime.date.fromisoformat(pd[:10])).days
            return age_days < FRESHNESS_DAYS_WORKDAY
        except ValueError:
            pass

    rel = (job.get("posted_date_relative") or "").lower()
    if rel:
        if any(x in rel for x in ["today", "just now", "1 minute", "2 minute",
                                   "3 minute", "4 minute", "5 minute"]):
            return True
        if any(x in rel for x in ["yesterday", "day", "week", "month"]):
            return False

    return True


# ── Workday radar ──────────────────────────────────────────────────────────────

class WorkdayRadar:
    MAX_PAGES = 10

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
                    "application_url": f"https://{self.host}/{self.site}{p.get('externalPath','')}",
                    "source": "workday_api",
                })
            offset += 20
            if offset >= data.get("total", 0):
                break
        return jobs

    def enrich(self, job):
        url = (
            f"https://{self.host}/wday/cxs/{self.tenant}/{self.site}"
            f"{job['_external_path']}"
        )
        try:
            info = http_get(url).json().get("jobPostingInfo", {})
        except requests.RequestException as e:
            print(f"WARN enrich {self.company} {job['job_id']}: {e}", file=sys.stderr)
            return job
        job["description"]     = strip_html(info.get("jobDescription", ""))[:3000]
        job["employment_type"] = info.get("timeType", "")
        job["posted_date"]     = info.get("startDate", "")
        return job


# ── Greenhouse radar ───────────────────────────────────────────────────────────

class GreenhouseRadar:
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
        return job


ATS_RADARS = {
    "workday":    WorkdayRadar,
    "greenhouse": GreenhouseRadar,
}


# ── Telegram ───────────────────────────────────────────────────────────────────

def send_telegram(text):
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        print(f"[DRY RUN — no Telegram creds]\n{text}\n")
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


def _age_str(ts_iso: str) -> str:
    """Return human-readable age like '8 min ago' from an ISO timestamp."""
    try:
        dt = datetime.datetime.fromisoformat(ts_iso.replace("Z", "+00:00"))
        secs = int((datetime.datetime.now(datetime.timezone.utc) - dt).total_seconds())
        if secs < 60:
            return f"{secs}s ago"
        if secs < 3600:
            return f"{secs // 60} min ago"
        return f"{secs // 3600}h {(secs % 3600) // 60}m ago"
    except Exception:
        return ts_iso[:10] if ts_iso else "unknown"


def format_alert(job, match, detected_at):
    priority  = match.get("priority", "MATCH")
    score     = match.get("score", "?")
    stage     = match.get("stage", 1)
    reason    = match.get("reason", "")
    missing   = match.get("missing_requirements") or []
    role_cat  = match.get("role_category", "")
    auth_flag = match.get("work_auth_flag", "none")

    # Header line
    if priority == "URGENT":
        header = "🔥🔥 NEW JOB — URGENT MATCH"
    elif priority == "HIGH":
        header = "🔥 NEW JOB — HIGH MATCH"
    else:
        header = "👀 NEW JOB — REVIEW"

    # Score / AI label
    score_label = f"{score}/100 (Gemini AI)" if stage == 2 else f"{score}/100 (keyword filter)"

    # Detected timestamp
    detected_display = detected_at[:19].replace("T", " ") + " UTC"

    # Posted: prefer ISO date string; fall back to relative
    posted_raw = job.get("posted_date", "") or ""
    if not posted_raw and job.get("created_at"):
        posted_raw = job["created_at"][:10]
    posted_display = posted_raw[:10] if posted_raw else (job.get("posted_date_relative") or "unknown")

    # Latency line
    created_ts = job.get("created_at", "")
    if created_ts:
        try:
            created  = datetime.datetime.fromisoformat(created_ts.replace("Z", "+00:00"))
            detected = datetime.datetime.fromisoformat(detected_at)
            lag_secs = int((detected - created).total_seconds())
            if lag_secs < 3600:
                latency_display = f"{lag_secs // 60} min {lag_secs % 60}s from posting to detection"
            else:
                latency_display = f"{lag_secs // 3600}h {(lag_secs % 3600) // 60}m from posting to detection"
        except Exception:
            latency_display = "Exact latency unavailable"
    else:
        latency_display = "Workday date-only — exact seconds unavailable"

    # Why it matches → up to 2 concise bullets split on sentence boundaries
    why_sentences = [s.strip() for s in re.split(r"(?<=[.!?])\s+", reason.strip()) if s.strip()]
    why_bullets = why_sentences[:2]

    # Gap line (only when there's a real gap worth showing)
    gap_line = ""
    if missing:
        gap_line = f"Gap: {missing[0]}"
    elif auth_flag == "sponsorship_needed":
        gap_line = "Gap: Work authorisation — sponsorship likely required"
    elif auth_flag == "check_required":
        gap_line = "Gap: Work authorisation — verify eligibility before applying"

    # Build message
    lines = [
        header,
        "",
        f"Company:  {job.get('company', '')}",
        f"Role:     {job.get('title', '')}",
        f"Location: {job.get('location', '')}",
        f"Detected: {detected_display}",
        f"Posted:   {posted_display}",
        f"Match:    {score_label}",
    ]
    if role_cat:
        lines.append(f"Category: {role_cat}")
    lines.append(f"Latency:  {latency_display}")

    lines.append("")
    lines.append("Why it matches:")
    for bullet in why_bullets:
        lines.append(f"• {bullet}")

    if gap_line:
        lines.append(f"Gap: {gap_line.removeprefix('Gap: ')}")

    lines.append("")
    lines.append(f"▶️ APPLY: {job.get('application_url', '')}")

    return "\n".join(lines)


def format_health_warning(company, last_ok, error):
    return (
        f"⚠️ JOBBEACON — fetch failure\n"
        f"Company: {company}\n"
        f"Last OK: {last_ok or 'never'}\n"
        f"Error: {error}\n"
        f"Check ATS endpoint."
    )


# ── Health tracking ────────────────────────────────────────────────────────────

def update_health(company, success, error_msg=None):
    e = db.get_health(company)
    if success:
        e["last_success"] = now_iso()
        e["consecutive_failures"] = 0
        e["last_error"] = None
        db.set_health(company, e)
        return
    e["last_error"] = (error_msg or "")[:400]
    e["consecutive_failures"] = e.get("consecutive_failures", 0) + 1
    if e["consecutive_failures"] < FAILURE_THRESHOLD:
        db.set_health(company, e)
        return
    last_warned = e.get("last_warning_sent")
    if last_warned:
        elapsed = now_epoch() - datetime.datetime.fromisoformat(last_warned).timestamp()
        if elapsed < FAILURE_COOLDOWN_SECS:
            db.set_health(company, e)
            return
    sent = send_telegram(format_health_warning(company, e["last_success"], e["last_error"]))
    if sent:
        e["last_warning_sent"] = now_iso()
    db.set_health(company, e)


# ── Main ───────────────────────────────────────────────────────────────────────

def main() -> dict:
    """Run one full radar sweep. Returns a summary dict."""
    db.init()
    run_start_epoch = now_epoch()
    run_start_iso   = now_iso()

    companies  = load_yaml(COMPANIES_FILE)["companies"]
    new_alerts = 0
    enrich_used = 0
    per_company: dict = {}
    using_ai = bool(os.environ.get("GEMINI_API_KEY"))

    for entry in companies:
        if not entry.get("enabled", True):
            continue
        company   = entry["company"]
        ats       = entry["ats"]
        radar_cls = ATS_RADARS.get(ats)
        if not radar_cls:
            print(f"SKIP {company}: no radar for '{ats}'", file=sys.stderr)
            continue

        radar = radar_cls(company, entry["config"])
        t0 = now_epoch()
        try:
            jobs = radar.list_jobs()
            update_health(company, success=True)
        except requests.RequestException as e:
            print(f"ERROR {company}: {e}", file=sys.stderr)
            update_health(company, success=False, error_msg=str(e))
            per_company[company] = {"fetch_seconds": round(now_epoch()-t0,2),
                                    "jobs_fetched": 0, "new_alerts": 0, "error": str(e)[:80]}
            continue

        fetched = len(jobs)
        alerted_this = 0

        for job in jobs:
            job = normalize(job)

            # 1. Dedup
            if db.is_seen(job["uid"]):
                continue

            # 2. Freshness gate
            if not is_fresh(job):
                db.record_job(job, run_start_iso, alerted_at=None,
                              match={"priority": "IGNORE", "reason": "stale"})
                continue

            # 3. Stage-1 hard filter
            alert_bool, match = should_alert(job)
            if not alert_bool:
                db.record_job(job, run_start_iso, alerted_at=None, match=match)
                continue

            # 4. Enrich Workday jobs to get real date + description
            if ats == "workday" and not job.get("description"):
                if enrich_used < MAX_ENRICH_PER_RUN:
                    job = radar.enrich(job)
                    enrich_used += 1
                    if not is_fresh(job):
                        db.record_job(job, run_start_iso, alerted_at=None,
                                      match={"priority": "IGNORE", "reason": "stale after enrichment"})
                        continue
                    alert_bool, match = should_alert(job)
                    if not alert_bool:
                        db.record_job(job, run_start_iso, alerted_at=None, match=match)
                        continue
                else:
                    print(f"NOTE: enrich cap hit; alerting {job['uid']} description-free",
                          file=sys.stderr)

            # 5. Alert
            detected_at = now_iso()
            priority = match.get("priority", "REVIEW")

            if priority in ("URGENT", "HIGH"):
                sent = send_telegram(format_alert(job, match, detected_at))
            else:
                sent = False
                print(f"REVIEW (score {match.get('score','?')}) "
                      f"{job['title']} @ {company} — saved, not alerted")

            if match.get("stage") == 2 and match.get("score") is None:
                db.append_ai_failure(job["uid"], company, job.get("title",""), run_start_iso)

            db.record_job(job, run_start_iso,
                          alerted_at=detected_at if sent else None,
                          match=match)
            if sent:
                new_alerts   += 1
                alerted_this += 1

        per_company[company] = {
            "fetch_seconds": round(now_epoch() - t0, 2),
            "jobs_fetched":  fetched,
            "new_alerts":    alerted_this,
        }

    run_end = now_epoch()
    total = db.total_tracked()
    db.append_run_log({
        "run_started_at":    run_start_iso,
        "run_duration_secs": round(run_end - run_start_epoch, 2),
        "trigger":           os.environ.get("GITHUB_EVENT_NAME", "http"),
        "ai_active":         using_ai,
        "enrich_calls_used": enrich_used,
        "per_company":       per_company,
        "new_alerts":        new_alerts,
        "total_tracked":     total,
    })

    summary = {
        "alerts":    new_alerts,
        "tracked":   total,
        "enrich":    enrich_used,
        "ai":        "gemini" if using_ai else "stage1_only",
        "duration":  round(run_end - run_start_epoch, 1),
        "companies": len(per_company),
    }
    print(
        f"Done. alerts={new_alerts} | tracked={total} | "
        f"enrich={enrich_used} | AI={'gemini' if using_ai else 'stage1_only'} | "
        f"{summary['duration']}s"
    )
    return summary


if __name__ == "__main__":
    main()
