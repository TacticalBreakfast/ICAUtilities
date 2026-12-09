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
  state     $STATE_DIRECTORY/state.json: the last-seen commit ids, plus a
            pending sync while one hasn't succeeded yet; failure.json: the
            failure being tracked for notifications; token.json: the daily
            token check and expiry warnings sent
  log       stdout/stderr (the systemd journal). Quiet when nothing changed.
  Discord   optional; posts when upstream changes, with the sync run's result,
            and on any failure. Off unless a webhook URL is configured.

The first run only records the current commits. A failed dispatch saves
nothing, so the next run tries again. Once a dispatch succeeds the commits are
saved with the sync marked pending -- before waiting for the run, so a crash
while waiting can't dispatch twice -- and the mark is cleared only when a sync
run succeeds. While a sync is pending, each run checks the workflow's newest
run: still going, wait; succeeded (ours, a manual one or the weekly backstop),
done; failed, dispatch again, up to MAX_SYNC_ATTEMPTS in all, then report it
as failing until some run succeeds.

Any failure exits non-zero and is reported to Discord, once and then once a
day while the same failure continues; a "recovered" message follows once the
checks are clean and nothing is pending. A transient error
while only *checking* -- a timeout, dropped connection, GitHub 5xx or rate
limit on any lookup, including waiting on a run just dispatched -- is reported
only after CHECK_ALERT_AFTER in a row. Everything else is reported at once: a
failed dispatch, a sync run that finishes unsuccessfully, and errors that don't
fix themselves (401 bad/expired token, 403 missing permission, 404 moved).

Once a day the token is checked with one request: an expired or revoked one
is reported then (not only at the next upstream change), and a warning is
posted 14, 3 and 1 days before its expiry date.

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
import http.client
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
# Dispatches per upstream change, the first included, before giving up and
# leaving it to a manual run or the weekly backstop.
MAX_SYNC_ATTEMPTS = 2
# Consecutive check-only failures before they're reported (~30 minutes).
CHECK_ALERT_AFTER = 3
# The token is checked once a day (one request), and a warning posted as its
# expiry date comes within each of these many days.
TOKEN_CHECK_EVERY = timedelta(hours=24)
TOKEN_WARN_DAYS = (14, 3, 1)

API = "https://api.github.com"
USER_AGENT = "gamedata-watch (+https://github.com/TacticalBreakfast/ICAUtilities)"
# Discord rejects some generic user agents; this is the form its docs ask for.
DISCORD_USER_AGENT = "DiscordBot (https://github.com/TacticalBreakfast/ICAUtilities, 1.0)"
DISCORD_WEBHOOK_RE = re.compile(r"^https://(?:ptb\.|canary\.)?discord(?:app)?\.com/api/webhooks/\d+/[\w-]+$")

COLOUR_INFO, COLOUR_OK, COLOUR_WARN, COLOUR_FAIL = 0x3498DB, 0x2ECC71, 0xF1C40F, 0xE74C3C


class WatchError(Exception):
    """A failure to report: logged, sent to Discord, exit 1. `check` marks one
    raised while only checking, which is reported only if it persists."""

    def __init__(self, message: str, check: bool = False):
        super().__init__(message)
        self.check = check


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

def request(method: str, url: str, token: str | None = None, body: dict | None = None,
            response_headers: dict | None = None):
    """Errors become WatchError. A *transient* error -- a timeout or dropped
    connection, HTTP 5xx, rate limiting -- on a GET (every lookup: upstream
    commits, the sync's runs and commits, the token check) is marked
    check-only, so a brief outage is reported only if it persists. Anything
    else is reported at once: errors that don't fix themselves (401 bad or
    expired token, 403 missing permission, 404 moved or renamed, other 4xx),
    and any error on the POST (the dispatch). Check-only is safe after a
    dispatch because the sync stays pending: if waiting on its run fails, the
    next check reads the run's real result.

    `response_headers`, if given, is filled with the reply's headers."""
    on_get = method == "GET"
    headers = {"Accept": "application/vnd.github+json", "User-Agent": USER_AGENT,
               "X-GitHub-Api-Version": "2022-11-28"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw = resp.read()
            if response_headers is not None:
                response_headers.update({k.lower(): v for k, v in resp.headers.items()})
            return resp.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as e:
        detail = e.read().decode(errors="replace")[:500]
        rate_limited = e.code == 429 or (e.code == 403 and e.headers.get("x-ratelimit-remaining") == "0")
        if rate_limited:
            reset = e.headers.get("x-ratelimit-reset")
            when = datetime.fromtimestamp(int(reset), timezone.utc).strftime("%H:%M UTC") if reset else "?"
            detail = f"rate limited until {when} -- {detail}"
        elif e.code == 401:
            detail = f"bad credentials (token expired or revoked?) -- {detail}"
        transient = rate_limited or e.code >= 500
        raise WatchError(f"{method} {url} -> HTTP {e.code}: {detail}", on_get and transient) from None
    except urllib.error.URLError as e:
        raise WatchError(f"{method} {url} -> {e.reason}", on_get) from None
    except (OSError, http.client.HTTPException) as e:
        # urllib wraps only a failure to connect in URLError; a timeout or a
        # dropped connection while waiting for or reading the reply arrives
        # raw (TimeoutError, ConnectionResetError, RemoteDisconnected, ...).
        raise WatchError(f"{method} {url} -> {type(e).__name__}: {e}", on_get) from None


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


def latest_run(token: str, since: str) -> dict | None:
    """The workflow's newest run created since `since` (any trigger), or None."""
    q = urllib.parse.urlencode({"branch": TARGET_REF, "created": f">={since}", "per_page": 1})
    _, body = request("GET", f"{API}/repos/{TARGET}/actions/workflows/{WORKFLOW}/runs?{q}", token)
    runs = body.get("workflow_runs") or []
    return runs[0] if runs else None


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


def load_state(path: Path) -> dict | None:
    if not path.is_file():
        return None
    state = json.loads(path.read_text())
    # The first version stored the commit ids alone.
    return state if "commits" in state else {"commits": state}


def check(args, discord: Discord) -> bool:
    """One run. Returns True if nothing is left pending (so a 'recovered'
    message may follow), False while a sync is still outstanding."""
    state_file = state_dir() / "state.json"
    state = load_state(state_file)
    current = latest_commits()

    if state is None:
        print("First run: recording the current upstream commits, not dispatching.")
        if args.dry_run:
            if "STATE_DIRECTORY" not in os.environ:
                print(f"[dry run] no state in {state_dir()} -- to compare with the service's, run\n"
                      "  sudo STATE_DIRECTORY=/var/lib/private/gamedata-watch python3 "
                      f"{sys.argv[0]} --dry-run")
        else:
            write_json(state_file, {"commits": current})
        return True

    changed = [p for p in PATHS if state["commits"].get(p) != current[p]]
    pending = state.get("pending")

    if changed:
        print("Upstream changed: " + ", ".join(f"{p} {current[p][:7]}" for p in changed))
        if args.dry_run:
            print(f"[dry run] would dispatch {WORKFLOW} on {TARGET}@{TARGET_REF}, then wait and report")
            discord.send("New game data upstream", upstream_links(current, changed), COLOUR_INFO,
                         [("Sync run", "*(dry run: not dispatched)*")])
            print("[dry run] state not saved")
            return True
        # A new change starts afresh, replacing any sync still pending.
        sync(discord, state_file, current, changed, attempt=1)
        return True

    if not pending:
        # Quiet on the routine run (every 10 minutes) so the journal shows
        # only changes, dispatches and errors; systemd still records each run.
        if args.dry_run:
            print("No upstream change.")
        return True

    # Nothing new upstream, but the last sync hasn't succeeded yet.
    if args.dry_run:
        print(f"Sync pending since {pending['since']} ({pending['attempts']} attempt(s)); "
              "[dry run] not checking it")
        return False
    token = github_token()
    run = latest_run(token, pending["since"])
    if run and run["status"] != "completed":
        print(f"Sync pending; run {run['html_url']} is still {run['status']}.")
        return False
    if run and run["conclusion"] == "success":
        write_json(state_file, {"commits": current})
        print(f"Pending sync done: run {run['html_url']} succeeded.")
        discord.send("Game data sync finished", upstream_links(current, pending["changed"]), COLOUR_OK,
                     [("Sync run", f"[success]({run['html_url']}) (seen on a later check)")])
        return True
    if pending["attempts"] < MAX_SYNC_ATTEMPTS:
        print(f"Last sync run failed; retrying (attempt {pending['attempts'] + 1} of {MAX_SYNC_ATTEMPTS}).")
        sync(discord, state_file, current, pending["changed"], pending["attempts"] + 1, pending["since"])
        return True
    raise WatchError(f"the sync for upstream changes in {', '.join(pending['changed'])} failed "
                     f"{pending['attempts']} times; not retrying again. It clears when any run of "
                     f"{WORKFLOW} succeeds: dispatch it by hand, or wait for the weekly run"
                     + (f". Last run: {run['html_url']}" if run else ""))


def sync(discord: Discord, state_file: Path, current: dict, changed: list, attempt: int,
         since: str | None = None) -> None:
    """Dispatch the sync, wait for it and report. Raises if it fails, leaving
    it pending; clears the pending mark if it succeeds."""
    links = upstream_links(current, changed)
    token = github_token()
    started = datetime.now(timezone.utc) - timedelta(seconds=30)  # allow for clock skew
    dispatch(token)
    write_json(state_file, {"commits": current, "pending": {
        "since": since or iso(started), "attempts": attempt, "changed": changed}})
    print(f"Dispatched {WORKFLOW} on {TARGET}@{TARGET_REF} (attempt {attempt}); waiting for the run.")

    run = find_run(token, started)
    title = "New game data upstream" if attempt == 1 else f"Retrying game data sync (attempt {attempt})"
    discord.send(title, links, COLOUR_INFO, [("Sync run", f"[started]({run['html_url']}) — result to follow")])
    run = wait_for_run(token, run)
    conclusion = run.get("conclusion") or "unknown"
    print(f"Sync run {run['html_url']} finished: {conclusion}")
    if conclusion != "success":
        retry = (" Will retry on the next check." if attempt < MAX_SYNC_ATTEMPTS
                 else " Not retrying again.")
        raise WatchError(f"upstream changed ({', '.join(changed)}), but the sync run "
                         f"finished '{conclusion}': {run['html_url']}.{retry}")

    write_json(state_file, {"commits": current})
    try:
        commit = sync_commit(token, started)
    except WatchError as e:
        print(f"WARNING: couldn't look up the sync's commit: {e}", file=sys.stderr)
        commit = False
    if commit is False:
        result = "Run succeeded (couldn't look up its commit)."
        colour = COLOUR_OK
    elif commit:
        result = f"Synced: [`{commit['sha'][:7]}`]({commit['html_url']}) — processing workflows follow from that commit."
        colour = COLOUR_OK
    else:
        result = "Run succeeded but committed nothing (the synced files were already up to date)."
        colour = COLOUR_WARN
    print(result)
    discord.send("Game data sync finished", links, colour,
                 [("Sync run", f"[{conclusion}]({run['html_url']})"), ("Result", result)])


def parse_expiry(value: str) -> datetime | None:
    """GitHub's github-authentication-token-expiration header, e.g.
    '2027-01-08 21:00:00 UTC' (or with a numeric offset)."""
    for fmt in ("%Y-%m-%d %H:%M:%S %Z", "%Y-%m-%d %H:%M:%S %z"):
        try:
            t = datetime.strptime(value.strip(), fmt)
            return t if t.tzinfo else t.replace(tzinfo=timezone.utc)
        except ValueError:
            pass
    try:
        t = datetime.fromisoformat(value.strip())
        return t if t.tzinfo else t.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def check_token(discord: Discord) -> None:
    """Once a day: one request with the token, so an expired or revoked token
    is reported within a day even when there's nothing to sync, and a warning
    is posted as its expiry date approaches. State in token.json."""
    path = state_dir() / "token.json"
    record = json.loads(path.read_text()) if path.is_file() else {}
    now = datetime.now(timezone.utc)
    if record.get("checked") and now - datetime.fromisoformat(record["checked"]) < TOKEN_CHECK_EVERY:
        return

    headers = {}
    request("GET", f"{API}/repos/{TARGET}", github_token(), response_headers=headers)  # 401 if expired
    raw = headers.get("github-authentication-token-expiration")
    expiry = parse_expiry(raw) if raw else None
    if raw and not expiry:
        print(f"WARNING: couldn't read the token's expiry date: {raw!r}", file=sys.stderr)
    if (expiry and expiry.isoformat()) != record.get("expiry"):
        record = {"expiry": expiry and expiry.isoformat(), "warned": []}  # new or renewed token

    if expiry:
        days_left = (expiry - now).total_seconds() / 86400
        due = [d for d in TOKEN_WARN_DAYS if days_left <= d and d not in record["warned"]]
        if due:
            when = expiry.strftime("%Y-%m-%d %H:%M UTC")
            print(f"Token expires {when} ({days_left:.1f} days).")
            discord.send("GitHub token expiring soon",
                         f"The gamedata-watch token expires **{when}** (in {max(days_left, 0):.0f} "
                         f"day{'s' if round(days_left) != 1 else ''}). Regenerate it (Settings → Developer "
                         f"settings → Fine-grained tokens → Regenerate) and replace "
                         f"`/etc/credstore/gamedata-watch.token`.", COLOUR_WARN)
            record["warned"] += due
    record["checked"] = now.isoformat()
    write_json(path, record)


# Failure notifications, tracked in failure.json:
#  - a check-only error is reported once it has happened CHECK_ALERT_AFTER
#    runs in a row (counting any failure), anything else at once;
#  - once reported, the same failure (ignoring numbers) is repeated only once
#    a day;
#  - the first clean run with nothing pending clears the record, posting
#    "recovered" only if something had been reported.
FAILURE_REMIND_AFTER = timedelta(hours=24)


def failure_key(message: str) -> str:
    """Two failures are 'the same' if they differ only in numbers (run ids,
    rate-limit reset times, ...)."""
    return re.sub(r"\d+", "#", message.strip().splitlines()[-1] if message.strip() else "")


def report_failure(discord: Discord, title: str, message: str, check_only: bool, dry_run: bool) -> None:
    path = state_dir() / "failure.json"
    last = json.loads(path.read_text()) if path.is_file() else None
    now = datetime.now(timezone.utc)
    key = failure_key(message)
    record = {"key": key, "since": last["since"] if last else now.isoformat(),
              "count": (last.get("count", 1) if last else 0) + 1,
              "notified": last.get("notified") if last else None}

    if check_only and not record["notified"] and record["count"] < CHECK_ALERT_AFTER:
        print(f"(check failure {record['count']} of {CHECK_ALERT_AFTER} in a row before alerting)",
              file=sys.stderr)
    elif (record["notified"] and last.get("key") == key
          and now - datetime.fromisoformat(record["notified"]) < FAILURE_REMIND_AFTER):
        print("(same failure as already reported; not notifying again yet)", file=sys.stderr)
    else:
        repeat = record["notified"] and last.get("key") == key
        discord.send(f"{title} (still failing)" if repeat else title,
                     f"```\n{message[-3800:]}\n```", COLOUR_FAIL)
        record["notified"] = now.isoformat()
    if not dry_run:
        write_json(path, record)


def report_recovery(discord: Discord) -> None:
    path = state_dir() / "failure.json"
    if not path.is_file():
        return
    record = json.loads(path.read_text())
    path.unlink()
    if record.get("notified"):
        print("Recovered from the earlier failure.")
        discord.send("gamedata-watch recovered",
                     f"Running normally again (failing since {record.get('since', '?')[:16]} UTC).", COLOUR_OK)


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
        settled = check(args, discord)
        if not args.dry_run:
            check_token(discord)
    except WatchError as e:
        print(f"ERROR: {e}", file=sys.stderr)
        report_failure(discord, "gamedata-watch failed", str(e), e.check, args.dry_run)
        sys.exit(1)
    except Exception:
        tb = traceback.format_exc()
        print(tb, file=sys.stderr)
        report_failure(discord, "gamedata-watch crashed", tb, False, args.dry_run)
        sys.exit(1)
    if settled and not args.dry_run:
        report_recovery(discord)


if __name__ == "__main__":
    main()
