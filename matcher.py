"""JobBeacon Phase 2: two-stage job matcher.

Stage 1 — free, deterministic, runs on every unseen job:
  - Hard-exclude seniority/unwanted patterns (VP, Director, …)
  - Role-family title match
  - Location gate
  - Experience year cap (from description)

Stage 2 — Gemini 3.1 Flash-Lite (cheapest stable model as of Aug 2026):
  - Runs ONLY on jobs that passed Stage 1
  - Semantic matching against full candidate profile
  - Returns validated JSON with score, flags, reason
  - On any AI failure: fall back to Stage-1 result, never crash the radar

Env var:  GEMINI_API_KEY  (Google AI Studio key)
Model:    gemini-3.1-flash-lite  (~$0.10/1M in, $0.40/1M out)
"""
import datetime
import json
import os
import re
import time
from pathlib import Path

import requests
import yaml

ROOT = Path(__file__).parent
_profile_cache = None

GEMINI_MODEL = "gemini-3.1-flash-lite"
GEMINI_URL = (
    f"https://generativelanguage.googleapis.com/v1beta/models/"
    f"{GEMINI_MODEL}:generateContent"
)


def _profile():
    global _profile_cache
    if _profile_cache is None:
        with open(ROOT / "profile.yaml") as f:
            _profile_cache = yaml.safe_load(f)
    return _profile_cache


# ─── Helpers ──────────────────────────────────────────────────────────────────

def _contains(patterns, text):
    t = text.lower()
    return any(p.lower() in t for p in patterns)


def _word_match(pattern, text):
    """Whole-word / phrase boundary match (handles 'vp', 'avp', etc.)."""
    core = re.escape(pattern.strip().lower().strip("() "))
    return bool(re.search(r"\b" + core + r"\b", text.lower()))


# ─── Stage 1: deterministic ───────────────────────────────────────────────────

def stage1(job):
    """Return (pass: bool, reason: str, base_priority: str, location_flag: str)."""
    p = _profile()
    title = (job.get("title") or "").lower()
    loc   = (job.get("location") or "").lower()
    desc  = (job.get("description") or "").lower()

    # 1. Hard-exclude seniority/title patterns
    for pat in p.get("hard_exclude_title", []):
        if _word_match(pat, title):
            return False, f"excluded title: '{pat.strip()}'", None, None

    # 2. Hard-exclude role types
    for pat in p.get("hard_exclude_role_type", []):
        if pat.lower() in title:
            return False, f"excluded role type: '{pat}'", None, None

    # 3. Experience cap: if description explicitly states N+ years > hard limit
    yoe = re.search(r"(\d+)\+?\s*years?\s*(?:of\s*)?experience", desc)
    if yoe:
        required = int(yoe.group(1))
        limit = p.get("experience", {}).get("hard_reject_above_years", 7)
        if required > limit:
            return False, f"requires {required}+ yrs (limit {limit})", None, None

    # 4. Role-family match (at least one family must hit)
    matched_priority, matched_family = 99, None
    for role in p.get("roles", []):
        if _contains(role["match_patterns"], title):
            if role["priority"] < matched_priority:
                matched_priority, matched_family = role["priority"], role["family"]

    # Quant semantic boost: check description for quant signals even if title didn't match
    if matched_family is None:
        quant_signals = [
            "probability", "statistics", "mathematical model", "optimization",
            "time series", "derivatives", "pricing model", "alpha", "signals",
            "systematic strateg", "portfolio construct", "risk model",
            "algorithmic trading", "market making", "market microstructure",
            "execution algorithm", "high frequency", "hft", "quantitative",
        ]
        if _contains(quant_signals, desc + " " + title):
            matched_priority, matched_family = 0, "Quant / Trading (semantic)"

    if matched_family is None:
        return False, "no role family matched", None, None

    base_priority = {0: "URGENT", 1: "HIGH", 2: "REVIEW"}.get(matched_priority, "REVIEW")

    # 5. Location gate
    locs = p.get("target_locations", {})
    india_all = locs.get("india", {}).get("tier_1", []) + locs.get("india", {}).get("tier_2", [])
    intl_all  = locs.get("international", [])
    is_remote = "remote" in loc

    india_hit = _contains(india_all, loc)
    intl_hit  = _contains(intl_all, loc)

    if not india_hit and not intl_hit and not is_remote:
        return False, f"location not targeted: '{loc}'", base_priority, "no_match"

    loc_flag = "india" if india_hit else ("remote" if is_remote else "international")

    return True, f"role '{matched_family}' @ {loc_flag}", base_priority, loc_flag


# ─── Stage 2: Gemini AI ───────────────────────────────────────────────────────

_SYSTEM = (
    "You are a precise job relevance scorer for a specific candidate. "
    "Return ONLY valid JSON matching the schema. No markdown, no prose."
)

_SCHEMA = """{
  "score": <integer 0-100>,
  "eligible": <true|false — can this candidate plausibly apply?>,
  "priority": <"URGENT"|"HIGH"|"REVIEW"|"IGNORE">,
  "role_category": <string — e.g. "Software Engineering", "Quant Research">,
  "skills_match": <float 0.0-1.0>,
  "experience_match": <float 0.0-1.0 — 1.0 = fresh grad is fine>,
  "education_match": <float 0.0-1.0>,
  "location_match": <true|false>,
  "sponsorship_status": <"NOT_REQUIRED"|"NOT_STATED"|"REQUIRED">,
  "missing_requirements": [<list of critical gaps, max 3 strings>],
  "reason": <string — 1-2 sentences explaining the score>
}"""


def _build_prompt(job):
    p = _profile()
    c = p["candidate"]
    thr = p.get("thresholds", {})

    candidate_block = (
        f"Name: {c['name']}\n"
        f"Education: {c['education']['degree']} {c['education']['field']}, "
        f"graduated {c.get('graduation_year', 2025)}\n"
        f"Experience: {c.get('experience_years', 0)} years (fresh graduate)\n"
        f"Primary skills: {', '.join(c['skills']['primary'])}\n"
        f"Secondary skills: {', '.join(c['skills']['secondary'])}\n"
        f"Domain knowledge: {', '.join(c['skills']['domain'])}\n"
        f"Target roles: {', '.join(r['family'] for r in p['roles'] if r['priority'] == 0)}\n"
        f"Target locations (preferred): India (Bengaluru, Mumbai, Gurugram, Hyderabad, Pune, Delhi/NCR)\n"
        f"Target locations (acceptable): Singapore, Hong Kong, London, New York, Amsterdam, Frankfurt\n"
        f"Work authorization: India ✓, others need verification\n"
    )

    job_block = (
        f"Company: {job.get('company', '')}\n"
        f"Title: {job.get('title', '')}\n"
        f"Location: {job.get('location', '')}\n"
        f"Employment type: {job.get('employment_type', 'not stated')}\n"
        f"Department: {job.get('department', 'not stated')}\n"
        f"Posted: {job.get('posted_date', 'unknown')}\n"
        f"Description (first 1200 chars):\n{(job.get('description') or '')[:1200]}\n"
    )

    score_guide = (
        f"Score thresholds: "
        f"URGENT={thr.get('urgent',90)}–100, "
        f"HIGH={thr.get('high',80)}–{thr.get('urgent',90)-1}, "
        f"REVIEW={thr.get('review',70)}–{thr.get('high',80)-1}, "
        f"IGNORE=0–{thr.get('review',70)-1}\n"
        "Key scoring factors:\n"
        "- Role relevance to candidate's target families (highest weight)\n"
        "- Fresh grad / 0 yrs experience eligibility\n"
        "- Location match\n"
        "- Skills overlap with Python/SQL/ML/Statistics\n"
        "- For quant roles: look for math/stats/programming signals, not just the word 'quant'\n"
        "- Penalize if role explicitly requires 3+ years senior experience\n"
    )

    return (
        f"CANDIDATE:\n{candidate_block}\n"
        f"JOB:\n{job_block}\n"
        f"SCORING GUIDE:\n{score_guide}\n"
        f"Return JSON matching this exact schema:\n{_SCHEMA}"
    )


def _call_gemini(prompt):
    """Call Gemini, return parsed dict or None. Never raises — all errors → None."""
    api_key = os.environ.get("GEMINI_API_KEY", "")
    if not api_key:
        return None

    payload = {
        "contents": [{"parts": [{"text": prompt}]}],
        "systemInstruction": {"parts": [{"text": _SYSTEM}]},
        "generationConfig": {
            "temperature": 0.1,
            "maxOutputTokens": 600,
            "responseMimeType": "application/json",
        },
    }

    for attempt in range(3):
        try:
            r = requests.post(
                f"{GEMINI_URL}?key={api_key}",
                json=payload,
                timeout=25,
            )
            if r.status_code == 429:
                wait = 10 * (attempt + 1)
                print(f"  Gemini rate-limit, waiting {wait}s…", flush=True)
                time.sleep(wait)
                continue
            if r.status_code != 200:
                print(f"  Gemini HTTP {r.status_code} (attempt {attempt+1})", flush=True)
                time.sleep(3)
                continue
            raw = r.json()["candidates"][0]["content"]["parts"][0]["text"]
            result = json.loads(raw)
            # Validate required fields
            required = {"score", "eligible", "priority", "reason"}
            if not required.issubset(result.keys()):
                print(f"  Gemini JSON missing fields: {required - result.keys()}", flush=True)
                time.sleep(2)
                continue
            return result
        except (KeyError, json.JSONDecodeError, ValueError) as e:
            print(f"  Gemini parse error (attempt {attempt+1}): {e}", flush=True)
            time.sleep(2)
        except requests.RequestException as e:
            print(f"  Gemini request error (attempt {attempt+1}): {type(e).__name__}", flush=True)
            time.sleep(3)
    return None


def stage2(job):
    """Returns parsed Gemini dict or None if unavailable/failed."""
    return _call_gemini(_build_prompt(job))


# ─── Combined entry point ─────────────────────────────────────────────────────

def should_alert(job):
    """
    Returns (alert: bool, match_data: dict).

    match_data always contains: stage, score, priority, eligible, reason,
    work_auth_flag, location_flag, missing_requirements, role_category,
    ai_started_at, ai_completed_at (None if AI not used).
    """
    p = _profile()
    thr = p.get("thresholds", {})
    urgent_t = thr.get("urgent", 90)
    high_t   = thr.get("high", 80)
    review_t = thr.get("review", 70)

    # ── Stage 1 ──────────────────────────────────────────────────────────────
    passed, reason, base_priority, loc_flag = stage1(job)
    if not passed:
        return False, {
            "stage": 1, "score": 0, "priority": "IGNORE",
            "eligible": False, "reason": reason,
            "work_auth_flag": "none", "location_flag": loc_flag,
            "missing_requirements": [], "role_category": "",
            "ai_started_at": None, "ai_completed_at": None,
        }

    # Base score without AI (used as fallback)
    base_score = {0: 78, 1: 72, 2: 65}.get(
        next((r["priority"] for r in p.get("roles", [])
              if _contains(r["match_patterns"], (job.get("title") or "").lower())), 2),
        65,
    )
    auth_flag = "none" if loc_flag == "india" else "check_required"

    # ── Stage 2: Gemini ───────────────────────────────────────────────────────
    ai_start = datetime.datetime.now(datetime.timezone.utc).isoformat()
    ai_result = stage2(job)
    ai_end = datetime.datetime.now(datetime.timezone.utc).isoformat()

    if ai_result is None:
        # AI unavailable — fall back to Stage 1 result
        alert = base_score >= review_t
        return alert, {
            "stage": 1, "score": base_score, "priority": base_priority,
            "eligible": True, "reason": reason + " (AI unavailable — Stage 1 only)",
            "work_auth_flag": auth_flag, "location_flag": loc_flag,
            "missing_requirements": [], "role_category": "",
            "ai_started_at": ai_start, "ai_completed_at": ai_end,
        }

    score    = int(ai_result.get("score", base_score))
    eligible = bool(ai_result.get("eligible", True))
    missing  = ai_result.get("missing_requirements") or []
    ai_reason = (ai_result.get("reason") or "").strip()
    role_cat  = ai_result.get("role_category", "")
    sponsor   = ai_result.get("sponsorship_status", "NOT_STATED")

    # Sponsorship flag overrides generic auth_flag when AI detected it
    if sponsor == "REQUIRED":
        auth_flag = "sponsorship_needed"
    elif sponsor == "NOT_REQUIRED":
        auth_flag = "none"

    if not eligible or score < review_t:
        return False, {
            "stage": 2, "score": score, "priority": "IGNORE",
            "eligible": eligible, "reason": ai_reason,
            "work_auth_flag": auth_flag, "location_flag": loc_flag,
            "missing_requirements": missing, "role_category": role_cat,
            "ai_started_at": ai_start, "ai_completed_at": ai_end,
        }

    # Compute final priority from score
    if score >= urgent_t:
        final_priority = "URGENT"
    elif score >= high_t:
        final_priority = "HIGH"
    else:
        final_priority = "REVIEW"

    alert = score >= review_t
    return alert, {
        "stage": 2, "score": score, "priority": final_priority,
        "eligible": eligible, "reason": ai_reason,
        "work_auth_flag": auth_flag, "location_flag": loc_flag,
        "missing_requirements": missing, "role_category": role_cat,
        "skills_match": ai_result.get("skills_match"),
        "experience_match": ai_result.get("experience_match"),
        "education_match": ai_result.get("education_match"),
        "ai_started_at": ai_start, "ai_completed_at": ai_end,
    }
