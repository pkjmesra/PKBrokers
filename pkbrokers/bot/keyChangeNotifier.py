"""Tell PKScreener to refresh the users' OTP PDFs as soon as a daily data key is created or changed.

The plan PDF (``<userid>.pdf`` on PKScreener's ``SubData`` branch) carries the data keys a console user
needs. A new trading day means a new key, so the PDFs built before it lack it until they are rebuilt.
This module dispatches PKScreener's ``18. Sub Data`` workflow with ``subtype=refreshkeys``, which
rebuilds every still-valid PDF with the SAME OTP (no OTP window changes).

Dispatching is idempotent (PDFs that are already current are skipped), so it is safe to send more than
once; it is best-effort and never raises.  It must run only AFTER the database holding the new key has
been published, because the PKScreener job reads the keys from the published database.
"""
import datetime
import os
from typing import Callable, Optional

PKSCREENER_REPO = "pkjmesra/PKScreener"
REFRESH_WORKFLOW = "w18-workflow-sub-data.yml"
DEFAULT_REF = "main"
# ``datakeys.createdAt`` newer than this means "a key was written/changed just now".  The single writer runs
# every 10 minutes, so a change is announced by two or three consecutive runs; every one is idempotent.
RECENT_WINDOW_MINUTES = 25

IST = datetime.timezone(datetime.timedelta(hours=5, minutes=30))


def latest_key_age_minutes(db, now: Optional[datetime.datetime] = None) -> Optional[float]:
    """Minutes since the newest ``datakeys`` row was written (None when there is no row/timestamp)."""
    try:
        if hasattr(db, "ensureDataKeysSchema"):
            db.ensureDataKeysSchema()
        result = db.execute_query("SELECT MAX(createdAt) FROM datakeys")
        row = result.fetchone() if result else None
        stamp = row[0] if row else None
        if not stamp:
            return None
        created = datetime.datetime.fromisoformat(str(stamp).replace("Z", "+00:00"))
        if created.tzinfo is None:
            created = created.replace(tzinfo=IST)
        now = now or datetime.datetime.now(datetime.timezone.utc)
        if now.tzinfo is None:
            now = now.replace(tzinfo=IST)
        return max(0.0, (now - created).total_seconds() / 60.0)
    except Exception:
        return None


def keys_recently_changed(db, window_minutes: float = RECENT_WINDOW_MINUTES, now=None) -> bool:
    age = latest_key_age_minutes(db, now)
    return age is not None and age <= window_minutes


def notify_keys_changed(reason: str = "", token: Optional[str] = None, ref: str = DEFAULT_REF,
                        post: Optional[Callable] = None, repo: str = PKSCREENER_REPO) -> bool:
    """Dispatch the PKScreener refresh workflow. True on HTTP 204; never raises."""
    token = token or os.environ.get("CI_PAT") or os.environ.get("GITHUB_TOKEN")
    if not token:
        print("keyChangeNotifier: no CI_PAT/GITHUB_TOKEN, cannot ask PKScreener to refresh the OTP PDFs")
        return False
    try:
        if post is None:
            import requests
            post = requests.post
        response = post(
            f"https://api.github.com/repos/{repo}/actions/workflows/{REFRESH_WORKFLOW}/dispatches",
            json={"ref": ref, "inputs": {"name": f"Data keys changed {reason}".strip()[:120], "subtype": "refreshkeys"}},
            headers={"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json"},
            timeout=20,
        )
        ok = getattr(response, "status_code", None) == 204
        print(f"keyChangeNotifier: refresh dispatched" if ok else
              f"keyChangeNotifier: dispatch failed (HTTP {getattr(response, 'status_code', '?')})")
        return ok
    except Exception as e:
        print(f"keyChangeNotifier: dispatch failed: {e}")
        return False
