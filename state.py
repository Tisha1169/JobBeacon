"""GCS-backed state manager for JobBeacon Cloud Run.

Replaces local JSON file I/O. Falls back to local files when
GCS_BUCKET env var is unset (useful for local testing).

Env vars:
  GCS_BUCKET  — e.g. "jobbeacon-state-abc123"  (required in Cloud Run)
"""
import json
import os
import sys
from pathlib import Path

_BUCKET = os.environ.get("GCS_BUCKET", "")
_LOCAL_ROOT = Path(__file__).parent

_client = None
_bucket_obj = None


def _gcs():
    global _client, _bucket_obj
    if _client is None:
        from google.cloud import storage
        _client = storage.Client()
        _bucket_obj = _client.bucket(_BUCKET)
    return _bucket_obj


def load(name: str, default):
    """Load JSON object from GCS (or local file if GCS_BUCKET unset)."""
    if not _BUCKET:
        path = _LOCAL_ROOT / name
        if path.exists():
            try:
                return json.loads(path.read_text())
            except json.JSONDecodeError:
                print(f"WARNING: {path} corrupt, resetting", file=sys.stderr)
        return default

    blob = _gcs().blob(name)
    try:
        text = blob.download_as_text()
        return json.loads(text)
    except Exception as e:
        # Object not found → first run, use default
        if "404" in str(e) or "No such object" in str(e) or "NotFound" in type(e).__name__:
            return default
        print(f"WARNING: GCS load {name} failed ({e}), using default", file=sys.stderr)
        return default


def save(name: str, data) -> None:
    """Save JSON object to GCS (or local file if GCS_BUCKET unset)."""
    text = json.dumps(data, indent=2, sort_keys=True)

    if not _BUCKET:
        (_LOCAL_ROOT / name).write_text(text)
        return

    blob = _gcs().blob(name)
    blob.upload_from_string(text, content_type="application/json")
