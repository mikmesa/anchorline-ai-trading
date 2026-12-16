"""Install the every-minute tick on cron-job.org through its REST API (no clicking through the website).

Reads CRONJOB_API_KEY and CRON_SECRET from .env.local (or the environment). Never prints either.
Idempotent: replaces jobs titled "anchorline:tick".

    python scripts/schedule_cron.py            install / replace, then verify it is enabled
    python scripts/schedule_cron.py --list     show every job on the account (title, enabled, URL, last status)
    python scripts/schedule_cron.py --disable  pause our job (kept, can be re-enabled by running install again)
"""
from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request

API = "https://api.cron-job.org"
TITLE = "anchorline:tick"
APP_URL = os.environ.get("PUBLIC_URL", "https://anchorline-ai-trading.vercel.app").rstrip("/")


def _load_env_file(path: str = ".env.local") -> None:
    if not os.path.exists(path):
        return
    for line in open(path, encoding="utf-8"):
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip())


def _api(key: str, path: str, method: str = "GET", body: dict | None = None) -> dict:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(f"{API}{path}", data=data, method=method,
                                 headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, timeout=30) as r:
                text = r.read().decode()
            time.sleep(1.5)  # the API is rate limited
            return json.loads(text) if text else {}
        except urllib.error.HTTPError as e:
            if e.code == 429 and attempt < 2:
                time.sleep(65)
                continue
            msg = e.read().decode()[:200]
            if e.code in (401, 403):
                raise SystemExit(f"cron-job.org refused the API key ({e.code}). Create one under Settings → API.")
            raise SystemExit(f"{method} {path} -> HTTP {e.code}: {msg}")
    raise SystemExit("cron-job.org rate limit: try again in a minute")


def main() -> None:
    _load_env_file()
    key, secret = os.environ.get("CRONJOB_API_KEY", ""), os.environ.get("CRON_SECRET", "")
    if not key:
        raise SystemExit("CRONJOB_API_KEY missing: add it to .env.local (cron-job.org → Settings → API).")
    jobs = _api(key, "/jobs").get("jobs", [])
    if "--list" in sys.argv:
        for j in jobs:
            print(f"{'on ' if j.get('enabled') else 'off'} {j.get('title','')[:30]:30} {j.get('url')}  "
                  f"last status={j.get('lastStatus')} last duration={j.get('lastDuration')}ms")
        return
    ours = [j for j in jobs if j.get("title") == TITLE]
    if "--disable" in sys.argv:
        for j in ours:
            _api(key, f"/jobs/{j['jobId']}", "PATCH", {"job": {"enabled": False}})
        print(f"disabled {len(ours)} job(s)")
        return
    if not secret:
        raise SystemExit("CRON_SECRET missing from .env.local")
    for j in ours:
        _api(key, f"/jobs/{j['jobId']}", "DELETE")
    created = _api(key, "/jobs", "PUT", {"job": {
        "url": f"{APP_URL}/api/cron/tick",
        "title": TITLE,
        "enabled": True,
        "saveResponses": True,
        "requestTimeout": 30,
        "requestMethod": 0,  # GET
        "schedule": {"timezone": "UTC", "expiresAt": 0, "hours": [-1], "mdays": [-1],
                     "minutes": [-1], "months": [-1], "wdays": [-1]},
        "extendedData": {"headers": {"Authorization": f"Bearer {secret}"}, "body": ""},
    }})
    job_id = created.get("jobId")
    detail = _api(key, f"/jobs/{job_id}").get("jobDetails", {})
    others = [j for j in jobs if j.get("title") != TITLE and "anchorline" in (j.get("url") or "")]
    print(f"installed {TITLE}: id={job_id} enabled={detail.get('enabled')} url={detail.get('url')} "
          f"every minute (UTC), timeout {detail.get('requestTimeout')}s")
    for j in others:
        print(f"note: another job also calls the app: '{j.get('title')}' enabled={j.get('enabled')} "
              f"last status={j.get('lastStatus')}")


if __name__ == "__main__":
    main()
