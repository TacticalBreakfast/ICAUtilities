#!/usr/bin/env python3
"""Start ArknightsGuideAssets' JSON sync as soon as upstream game data changes.

ArknightsAssets/ArknightsGamedata updates a few times a month, minutes after a
patch, but the sync workflow there (sparse_sync_jsons.yml) only ran on a daily
cron. This runs every few minutes on the home server instead: it asks GitHub
for the newest upstream commit touching each folder the sync copies, and when
any of them has moved it dispatches the sync workflow. Downstream processing in
ArknightsGuideAssets already triggers on the sync's commit.

  reads     public GitHub API, unauthenticated -- 3 requests a run, well
            under the 60/hour anonymous limit at a 10-minute interval
  writes    one workflow dispatch, with a fine-grained token (TacticalBreakfast,
            ArknightsGuideAssets only, Actions: read and write)
  state     the last-seen commit ids, in $STATE_DIRECTORY/state.json

The first run only records the current commits. State is saved only after a
dispatch succeeds, so a failed dispatch is retried on the next run. Any error
exits non-zero, which systemd logs (journalctl -u gamedata-watch).

The token is read from $CREDENTIALS_DIRECTORY/token (systemd LoadCredential),
or from the file named by $GAMEDATA_WATCH_TOKEN_FILE when run by hand.

  gamedata-watch.py             check, and dispatch if anything changed
  gamedata-watch.py --dry-run   check and report; dispatch and save nothing
"""
import argparse
import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

UPSTREAM = "ArknightsAssets/ArknightsGamedata"
UPSTREAM_BRANCH = "master"
# Must match the sparse-checkout list in sparse_sync_jsons.yml.
PATHS = ["en/gamedata/excel", "cn/gamedata/excel", "jp/gamedata/excel"]

TARGET = "TacticalBreakfast/ArknightsGuideAssets"
WORKFLOW = "sparse_sync_jsons.yml"
TARGET_REF = "main"

API = "https://api.github.com"
USER_AGENT = "gamedata-watch"


def request(method: str, url: str, token: str | None = None, body: dict | None = None):
    headers = {"Accept": "application/vnd.github+json", "User-Agent": USER_AGENT,
               "X-GitHub-Api-Version": "2022-11-28"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw = resp.read()
            return resp.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as e:
        detail = e.read().decode(errors="replace")[:500]
        if e.code in (403, 429) and e.headers.get("x-ratelimit-remaining") == "0":
            detail = f"rate limited until {e.headers.get('x-ratelimit-reset')} (epoch) -- {detail}"
        sys.exit(f"ERROR: {method} {url} -> HTTP {e.code}: {detail}")
    except urllib.error.URLError as e:
        sys.exit(f"ERROR: {method} {url} -> {e.reason}")


def latest_commits() -> dict:
    """The newest upstream commit id touching each watched folder."""
    found = {}
    for path in PATHS:
        q = urllib.parse.urlencode({"sha": UPSTREAM_BRANCH, "path": path, "per_page": 1})
        _, commits = request("GET", f"{API}/repos/{UPSTREAM}/commits?{q}")
        if not commits:
            sys.exit(f"ERROR: no commits found for {UPSTREAM}:{path} -- has the folder moved?")
        found[path] = commits[0]["sha"]
    return found


def read_token() -> str:
    cred_dir = os.environ.get("CREDENTIALS_DIRECTORY")
    path = Path(cred_dir) / "token" if cred_dir else None
    if not path and os.environ.get("GAMEDATA_WATCH_TOKEN_FILE"):
        path = Path(os.environ["GAMEDATA_WATCH_TOKEN_FILE"])
    if not path or not path.is_file():
        sys.exit("ERROR: no token -- set LoadCredential=token:... in the service, "
                 "or GAMEDATA_WATCH_TOKEN_FILE when running by hand")
    token = path.read_text().strip()
    if not token:
        sys.exit(f"ERROR: token file {path} is empty")
    return token


def dispatch(token: str) -> None:
    url = f"{API}/repos/{TARGET}/actions/workflows/{WORKFLOW}/dispatches"
    status, _ = request("POST", url, token, {"ref": TARGET_REF})
    if status != 204:
        sys.exit(f"ERROR: dispatch returned HTTP {status}, expected 204")


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--dry-run", action="store_true", help="report only; dispatch and save nothing")
    args = ap.parse_args()

    state_dir = Path(os.environ.get("STATE_DIRECTORY")
                     or Path.home() / ".local" / "state" / "gamedata-watch")
    state_file = state_dir / "state.json"
    seen = json.loads(state_file.read_text()) if state_file.is_file() else None
    current = latest_commits()

    if seen is None:
        print("First run: recording the current upstream commits, not dispatching.")
    else:
        changed = [p for p in PATHS if seen.get(p) != current[p]]
        if not changed:
            # Quiet on the routine run (every 10 minutes) so the journal shows
            # only changes, dispatches and errors; systemd still records each run.
            if args.dry_run:
                print("No upstream change.")
            return
        print("Upstream changed: " + ", ".join(f"{p} {current[p][:7]}" for p in changed))
        if args.dry_run:
            print(f"[dry run] would dispatch {WORKFLOW} on {TARGET}@{TARGET_REF}")
        else:
            dispatch(read_token())
            print(f"Dispatched {WORKFLOW} on {TARGET}@{TARGET_REF}.")

    if args.dry_run:
        print("[dry run] state not saved")
        return
    state_dir.mkdir(parents=True, exist_ok=True)
    tmp = state_file.with_suffix(".tmp")
    tmp.write_text(json.dumps(current, indent=2) + "\n")
    tmp.replace(state_file)


if __name__ == "__main__":
    main()
