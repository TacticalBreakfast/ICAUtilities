#!/usr/bin/env python3
"""Start ArknightsGuideAssets' JSON sync as soon as upstream game data changes.

ArknightsAssets/ArknightsGamedata updates a few times a month, minutes after a
patch, but the sync workflow there (sparse_sync_jsons.yml) only ran on a daily
cron. This runs every few minutes on the home server instead: it asks GitHub
for the newest upstream commit touching each folder the sync copies, and when
any of them has moved it dispatches the sync workflow, waits for that run to
finish and reports the result. Downstream processing in ArknightsGuideAssets
already triggers on the sync's commit.

  reads     upstream: public GitHub API, unauthenticated -- 3 requests a run,
            well under the 60/hour anonymous limit at a 10-minute interval.
            ArknightsGuideAssets' runs and commits: with the token.
  writes    one workflow dispatch, with a fine-grained token (TacticalBreakfast,
            ArknightsGuideAssets only, Actions: read and write)
  state     the last-seen commit ids, in $STATE_DIRECTORY/state.json
  log       stdout/stderr (the systemd journal). Quiet when nothing changed.
  Discord   optional; posts when upstream changes, with the sync run's result,
            and on any failure. Off unless a webhook URL is configured.

The first run only records the current commits. State is saved as soon as a
dispatch succeeds -- before waiting for the run -- so a crash while waiting
can't dispatch twice; a failed dispatch saves nothing and is retried on the
next run. Any failure exits non-zero and is reported to Discord -- once, then
once a day while the same failure continues, then a "recovered" message.

Secrets are files, read from $CREDENTIALS_DIRECTORY (systemd LoadCredential):

  gamedata-watch.token             the GitHub token (required to dispatch)
  gamedata-watch.discord_webhook   the Discord webhook URL (optional)

When run by hand, point at them with $GAMEDATA_WATCH_TOKEN_FILE and
$GAMEDATA_WATCH_DISCORD_WEBHOOK_FILE instead.

Plain settings, from the environment (EnvironmentFile= in the service):

  DISCORD_PING_USER   a Discord user id (digits) to @-mention in every
                      message; optional

  gamedata-watch.py                check, and dispatch if anything changed
  gamedata-watch.py --dry-run      check and report; dispatch, notify and save
                                   nothing (prints the Discord message instead)
  gamedata-watch.py --test-notify  send a test message to Discord and exit
"""
import argparse
import json
import os
import re
import sys
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

UPSTREAM = "ArknightsAssets/ArknightsGamedata"
UPSTREAM_BRANCH = "master"
# Must match the sparse-checkout list in sparse_sync_jsons.yml.
PATHS = ["en/gamedata/excel", "cn/gamedata/excel", "jp/gamedata/excel"]

TARGET = "TacticalBreakfast/ArknightsGuideAssets"
WORKFLOW = "sparse_sync_jsons.yml"
TARGET_REF = "main"
# The sync's commit message (sparse_sync_jsons.yml), to find what it pushed.
SYNC_COMMIT_PREFIX = "Auto-sync"

# Waiting for the dispatched run: it usually takes about 2 minutes.
RUN_APPEAR_TIMEOUT = 180   # seconds for the dispatched run to show up
RUN_FINISH_TIMEOUT = 2400  # seconds for it to finish
POLL_INTERVAL = 20

API = "https://api.github.com"
USER_AGENT = "gamedata-watch (+https://github.com/TacticalBreakfast/ICAUtilities)"
# Discord rejects some generic user agents; this is the form its docs ask for.
DISCORD_USER_AGENT = "DiscordBot (https://github.com/TacticalBreakfast/ICAUtilities, 1.0)"
DISCORD_WEBHOOK_RE = re.compile(r"^https://(?:ptb\.|canary\.)?discord(?:app)?\.com/api/webhooks/\d+/[\w-]+$")

COLOUR_INFO, COLOUR_OK, COLOUR_WARN, COLOUR_FAIL = 0x3498DB, 0x2ECC71, 0xF1C40F, 0xE74C3C


class WatchError(Exception):
    """A failure to report: logged, sent to Discord, exit 1."""


# ---------------------------------------------------------------- settings

def secret(name: str, env_var: str) -> str | None:
    """A credential's contents, or None if it isn't configured."""
    cred_dir = os.environ.get("CREDENTIALS_DIRECTORY")
    candidates = [Path(cred_dir) / name] if cred_dir else []
    if os.environ.get(env_var):
        candidates.append(Path(os.environ[env_var]))
    for path in candidates:
        if path.is_file():
            value = path.read_text().strip()
            return value or None
    return None


def github_token() -> str:
    token = secret("gamedata-watch.token", "GAMEDATA_WATCH_TOKEN_FILE")
    if not token:
        raise WatchError("no GitHub token -- expected /etc/credstore/gamedata-watch.token "
                         "(or GAMEDATA_WATCH_TOKEN_FILE when running by hand)")
    return token


class Discord:
    """Posts to a webhook if one is configured; otherwise does nothing. Never
    raises: a notification failure is logged, not allowed to hide the event."""

    def __init__(self, dry_run: bool):
        self.dry_run = dry_run
        self.url = secret("gamedata-watch.discord_webhook", "GAMEDATA_WATCH_DISCORD_WEBHOOK_FILE")
        self.ping = os.environ.get("DISCORD_PING_USER", "").strip() or None
        self.problems = []
        if self.url and not DISCORD_WEBHOOK_RE.match(self.url):
            self.problems.append("the Discord webhook URL doesn't look like one -- notifications off")
            self.url = None
        if self.ping and not self.ping.isdigit():
            self.problems.append(f"DISCORD_PING_USER={self.ping!r} isn't a numeric user id -- not pinging")
            self.ping = None

    def send(self, title: str, description: str, colour: int, fields: list | None = None) -> None:
        embed = {"title": title[:256], "description": description[:4000], "color": colour,
                 "timestamp": datetime.now(timezone.utc).isoformat(),
                 "footer": {"text": "gamedata-watch"}}
        if fields:
            embed["fields"] = [{"name": n[:256], "value": v[:1024], "inline": False} for n, v in fields]
        payload = {"username": "gamedata-watch", "embeds": [embed],
                   # Only the configured user is ever pinged, whatever the text
                   # says (journal/error text could contain @everyone).
                   "allowed_mentions": {"parse": [], "users": [self.ping] if self.ping else []}}
        if self.ping:
            payload["content"] = f"<@{self.ping}>"

        if self.dry_run:
            print("[dry run] Discord message:\n" + json.dumps(payload, indent=2, ensure_ascii=False))
            return
        if not self.url:
            return
        req = urllib.request.Request(self.url, data=json.dumps(payload).encode(), method="POST",
                                     headers={"Content-Type": "application/json",
                                              "User-Agent": DISCORD_USER_AGENT})
        try:
            with urllib.request.urlopen(req, timeout=30):
                pass
        except urllib.error.HTTPError as e:
            # Don't echo the URL: it is the secret.
            print(f"WARNING: Discord webhook -> HTTP {e.code}: "
                  f"{e.read().decode(errors='replace')[:300]}", file=sys.stderr)
        except Exception as e:
            print(f"WARNING: Discord webhook -> {e}", file=sys.stderr)


# ---------------------------------------------------------------- GitHub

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
            reset = e.headers.get("x-ratelimit-reset")
            when = datetime.fromtimestamp(int(reset), timezone.utc).strftime("%H:%M UTC") if reset else "?"
            detail = f"rate limited until {when} -- {detail}"
        elif e.code == 401:
            detail = f"bad credentials (token expired or revoked?) -- {detail}"
        raise WatchError(f"{method} {url} -> HTTP {e.code}: {detail}") from None
    except urllib.error.URLError as e:
        raise WatchError(f"{method} {url} -> {e.reason}") from None


def latest_commits() -> dict:
    """The newest upstream commit id touching each watched folder."""
    found = {}
    for path in PATHS:
        q = urllib.parse.urlencode({"sha": UPSTREAM_BRANCH, "path": path, "per_page": 1})
        _, commits = request("GET", f"{API}/repos/{UPSTREAM}/commits?{q}")
        if not commits:
            raise WatchError(f"no commits found for {UPSTREAM}:{path} -- has the folder moved?")
        found[path] = commits[0]["sha"]
    return found


def dispatch(token: str) -> None:
    url = f"{API}/repos/{TARGET}/actions/workflows/{WORKFLOW}/dispatches"
    status, _ = request("POST", url, token, {"ref": TARGET_REF})
    if status != 204:
        raise WatchError(f"dispatch returned HTTP {status}, expected 204")


def iso(t: datetime) -> str:
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def find_run(token: str, since: datetime) -> dict:
    """The dispatched run: the oldest workflow_dispatch run created since `since`."""
    q = urllib.parse.urlencode({"event": "workflow_dispatch", "branch": TARGET_REF,
                                "created": f">={iso(since)}", "per_page": 10})
    url = f"{API}/repos/{TARGET}/actions/workflows/{WORKFLOW}/runs?{q}"
    deadline = time.monotonic() + RUN_APPEAR_TIMEOUT
    while True:
        _, body = request("GET", url, token)
        runs = sorted(body.get("workflow_runs") or [], key=lambda r: r["created_at"])
        if runs:
            return runs[0]
        if time.monotonic() > deadline:
            raise WatchError(f"dispatched {WORKFLOW}, but no run appeared within "
                             f"{RUN_APPEAR_TIMEOUT // 60} minutes")
        time.sleep(POLL_INTERVAL)


def wait_for_run(token: str, run: dict) -> dict:
    url = f"{API}/repos/{TARGET}/actions/runs/{run['id']}"
    deadline = time.monotonic() + RUN_FINISH_TIMEOUT
    while run.get("status") != "completed":
        if time.monotonic() > deadline:
            raise WatchError(f"sync run still {run.get('status')} after "
                             f"{RUN_FINISH_TIMEOUT // 60} minutes: {run['html_url']}")
        time.sleep(POLL_INTERVAL)
        _, run = request("GET", url, token)
    return run


def sync_commit(token: str, since: datetime) -> dict | None:
    """The commit the sync pushed, if it pushed one."""
    q = urllib.parse.urlencode({"sha": TARGET_REF, "since": iso(since), "per_page": 20})
    _, commits = request("GET", f"{API}/repos/{TARGET}/commits?{q}", token)
    for c in commits or []:
        if c["commit"]["message"].startswith(SYNC_COMMIT_PREFIX):
            return c
    return None


# ---------------------------------------------------------------- main

def upstream_links(current: dict, changed: list) -> str:
    return "\n".join(f"`{p}` → [`{current[p][:7]}`](https://github.com/{UPSTREAM}/commit/{current[p]})"
                     for p in changed)


def state_dir() -> Path:
    return Path(os.environ.get("STATE_DIRECTORY")
                or Path.home() / ".local" / "state" / "gamedata-watch")


def write_json(path: Path, data) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=2) + "\n")
    tmp.replace(path)


def check(args, discord: Discord) -> None:
    state_file = state_dir() / "state.json"
    seen = json.loads(state_file.read_text()) if state_file.is_file() else None
    current = latest_commits()

    if seen is None:
        print("First run: recording the current upstream commits, not dispatching.")
        if not args.dry_run:
            write_json(state_file, current)
        return

    changed = [p for p in PATHS if seen.get(p) != current[p]]
    if not changed:
        # Quiet on the routine run (every 10 minutes) so the journal shows
        # only changes, dispatches and errors; systemd still records each run.
        if args.dry_run:
            print("No upstream change.")
        return

    links = upstream_links(current, changed)
    print("Upstream changed: " + ", ".join(f"{p} {current[p][:7]}" for p in changed))
    if args.dry_run:
        print(f"[dry run] would dispatch {WORKFLOW} on {TARGET}@{TARGET_REF}, then wait and report")
        discord.send("New game data upstream", links, COLOUR_INFO,
                     [("Sync run", "*(dry run: not dispatched)*")])
        print("[dry run] state not saved")
        return

    token = github_token()
    started = datetime.now(timezone.utc) - timedelta(seconds=30)  # allow for clock skew
    dispatch(token)
    write_json(state_file, current)
    print(f"Dispatched {WORKFLOW} on {TARGET}@{TARGET_REF}; waiting for the run.")

    run = find_run(token, started)
    discord.send("New game data upstream", links, COLOUR_INFO,
                 [("Sync run", f"[started]({run['html_url']}) — result to follow")])
    run = wait_for_run(token, run)
    conclusion = run.get("conclusion") or "unknown"
    print(f"Sync run {run['html_url']} finished: {conclusion}")
    if conclusion != "success":
        raise WatchError(f"upstream changed ({', '.join(changed)}), but the sync run "
                         f"finished '{conclusion}': {run['html_url']}")

    commit = sync_commit(token, started)
    if commit:
        result = f"Synced: [`{commit['sha'][:7]}`]({commit['html_url']}) — processing workflows follow from that commit."
        colour = COLOUR_OK
    else:
        result = "Run succeeded but committed nothing (the synced files were already up to date)."
        colour = COLOUR_WARN
    print(result)
    discord.send("Game data sync finished", links, colour,
                 [("Sync run", f"[{conclusion}]({run['html_url']})"), ("Result", result)])


# A failure that keeps happening (expired token, upstream folder moved, ...)
# would otherwise alert every 10 minutes. The last one reported is kept in
# failure.json: the same failure is reported again only once a day, and the
# first clean run afterwards says it has recovered.
FAILURE_REMIND_AFTER = timedelta(hours=24)


def failure_key(message: str) -> str:
    """Two failures are 'the same' if they differ only in numbers (run ids,
    rate-limit reset times, ...)."""
    return re.sub(r"\d+", "#", message.strip().splitlines()[-1] if message.strip() else "")


def report_failure(discord: Discord, title: str, message: str, dry_run: bool) -> None:
    path = state_dir() / "failure.json"
    last = json.loads(path.read_text()) if path.is_file() else None
    now = datetime.now(timezone.utc)
    key = failure_key(message)
    same = last and last.get("key") == key
    if same and now - datetime.fromisoformat(last["notified"]) < FAILURE_REMIND_AFTER:
        print("(same failure as already reported; not notifying again yet)", file=sys.stderr)
        return
    discord.send(f"{title} (still failing)" if same else title, f"```\n{message[-3800:]}\n```", COLOUR_FAIL)
    if not dry_run:
        write_json(path, {"key": key, "notified": now.isoformat(),
                          "since": last["since"] if same else now.isoformat()})


def report_recovery(discord: Discord) -> None:
    path = state_dir() / "failure.json"
    if not path.is_file():
        return
    since = json.loads(path.read_text()).get("since", "?")
    print("Recovered from the earlier failure.")
    discord.send("gamedata-watch recovered", f"Running normally again (failing since {since[:16]} UTC).",
                 COLOUR_OK)
    path.unlink()


def main():
    sys.stdout.reconfigure(line_buffering=True)  # keep stdout and stderr in order in the journal
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--dry-run", action="store_true",
                    help="report only; dispatch, notify and save nothing")
    ap.add_argument("--test-notify", action="store_true", help="send a test Discord message and exit")
    args = ap.parse_args()

    discord = Discord(args.dry_run)
    for problem in discord.problems:
        print(f"WARNING: {problem}", file=sys.stderr)

    if args.test_notify:
        if not discord.url and not args.dry_run:
            sys.exit("ERROR: no Discord webhook configured")
        discord.send("Test message", "gamedata-watch can reach this channel.", COLOUR_INFO)
        if not args.dry_run:
            print("Test message sent.")
        return

    try:
        check(args, discord)
    except WatchError as e:
        print(f"ERROR: {e}", file=sys.stderr)
        report_failure(discord, "gamedata-watch failed", str(e), args.dry_run)
        sys.exit(1)
    except Exception:
        tb = traceback.format_exc()
        print(tb, file=sys.stderr)
        report_failure(discord, "gamedata-watch crashed", tb, args.dry_run)
        sys.exit(1)
    if not args.dry_run:
        report_recovery(discord)


if __name__ == "__main__":
    main()
