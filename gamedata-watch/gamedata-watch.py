#!/usr/bin/env python3
"""Keep Iron Carrot Archives' game data flowing: dispatch ArknightsGuideAssets'
syncs when upstream changes, and update the site once the assets settle.

Runs every 10 minutes on the home server (systemd timer). Three watches, each
with its own state and its own failure reporting, so one failing never stops
the others:

  gamedata  ArknightsAssets/ArknightsGamedata (master): the newest commit
            touching each EN/CN/JP gamedata/excel folder. Any change ->
            dispatch sparse_sync_jsons.yml in ArknightsGuideAssets.
  images    ArknightsAssets/ArknightsAssets2 (cn): the branch's newest commit
            first (one request); only if it moved, the four image folders
            sparse_sync.yml copies. A client update arrives in segments over
            up to ~4 hours, so a change to our folders waits until the update
            is complete -- a "segment hot_update_list" or final "N/N" commit,
            or 2 hours with no new commit (some updates never finish) --
            then dispatches sparse_sync.yml.
  site      ArknightsGuideAssets' newest commit on main against
            IronCarrotArchives' assets/game_img submodule pointer. When they
            differ, the commit is SETTLE_TIME old, nothing is queued or
            running in ArknightsGuideAssets (runs older than STALE_RUN are
            ignored and reported once) and no sync dispatched here is still
            waiting to start -> dispatch hugo.yaml in IronCarrotArchives with
            assets_ref=<commit>: it moves the pointer in its bot commit and
            builds and deploys with it.

Nothing waits inside a run. A dispatch is saved as *pending* straight away
(so a crash can't dispatch twice); later runs find its workflow run and read
the result. A failed run is dispatched once more (MAX_ATTEMPTS in all), then
reported as failing until it clears: for the syncs, any later successful run
of the workflow (by hand, or the weekly backstop); for the site, the pointer
reaching that commit, or a newer assets commit (which starts afresh). A new
upstream change while a sync run is still going waits for that run to finish.

  reads     GitHub API with the token (5000 requests/hour): normally 6 a run
  writes    workflow dispatches only, with a fine-grained token
            (TacticalBreakfast; ArknightsGuideAssets and IronCarrotArchives;
            Contents: read, Actions: read and write)
  state     $STATE_DIRECTORY/state.json: per watch, what was last seen and any
            pending dispatch; failure.json: failures being tracked for
            notifications, per watch; token.json: the daily token check
  log       stdout/stderr (the systemd journal). Quiet when nothing changed.
  Discord   optional; posts on upstream changes, results and failures. Off
            unless a webhook URL is configured.

Failures exit non-zero and go to Discord: once, then once a day while the same
failure continues; "recovered" follows once that watch is clean with nothing
pending. A transient error while only checking (timeout, dropped connection,
GitHub 5xx or rate limit on a lookup) is reported only after CHECK_ALERT_AFTER
in a row. Everything else is reported at once: a failed dispatch, a run that
failed and won't be retried, errors that don't fix themselves (401 bad/expired
token, 403 missing permission, 404 moved).

Once a day the token is checked with one request; a warning is posted 14, 3
and 1 days before its expiry date.

Secrets are files, read from $CREDENTIALS_DIRECTORY (systemd LoadCredential):

  gamedata-watch.token             the GitHub token (required)
  gamedata-watch.discord_webhook   the Discord webhook URL (optional)

When run by hand, point at them with $GAMEDATA_WATCH_TOKEN_FILE and
$GAMEDATA_WATCH_DISCORD_WEBHOOK_FILE instead. Without a token, a --dry-run
reads anonymously (60 requests/hour).

Plain settings, from the environment (EnvironmentFile= in the service):

  DISCORD_PING_USER   a Discord user id (digits) to @-mention in every
                      message; optional

  gamedata-watch.py                check, and dispatch what's due
  gamedata-watch.py --dry-run      check and report; dispatch, notify and save
                                   nothing (prints the Discord messages instead)
  gamedata-watch.py --test-notify  send a test message to Discord and exit
"""
import argparse
import http.client
import json
import os
import re
import sys
import traceback
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

# ArknightsGuideAssets: where the syncs run and commit.
ASSETS = "TacticalBreakfast/ArknightsGuideAssets"
ASSETS_REF = "main"

GAMEDATA_UPSTREAM = "ArknightsAssets/ArknightsGamedata"
GAMEDATA_BRANCH = "master"
# Must match the sparse-checkout list in sparse_sync_jsons.yml.
GAMEDATA_PATHS = ["en/gamedata/excel", "cn/gamedata/excel", "jp/gamedata/excel"]
GAMEDATA_WORKFLOW = "sparse_sync_jsons.yml"

IMAGES_UPSTREAM = "ArknightsAssets/ArknightsAssets2"
IMAGES_BRANCH = "cn"
# Must match the sparse-checkout list in sparse_sync.yml.
IMAGES_PATHS = ["assets/dyn/arts/charavatars", "assets/dyn/arts/skills",
                "assets/dyn/arts/ui/subprofessionicon", "assets/dyn/arts/profession_large_hub"]
IMAGES_WORKFLOW = "sparse_sync.yml"
# Upstream commits are "update <version> segment <n>/<total>", ending with
# "update <version> segment hot_update_list" (the last numbered segment isn't
# always total/total).
UPDATE_DONE_RE = re.compile(r"segment (?:hot_update_list|(\d+)/\1)\s*$")
# An update with no completion commit counts as done after this long quiet.
# Gaps of an hour between segments happen (Dec 2 2026: 60 min 12 s), so an
# hour would sync some updates twice; only updates that never finish (rare)
# wait this long.
QUIET_PERIOD = timedelta(hours=2)

SITE = "TacticalBreakfast/IronCarrotArchives"
SITE_REF = "main"
SITE_WORKFLOW = "hugo.yaml"
SITE_SUBMODULE = "assets/game_img"
# The newest assets commit must be this old (processing runs started by a
# sync's push appear within seconds) ...
SETTLE_TIME = timedelta(minutes=5)
# ... and nothing may be running in ArknightsGuideAssets, except runs this old,
# taken to be stuck (reported once, then ignored).
STALE_RUN = timedelta(hours=1)

# The syncs' commit message, to find what a run pushed.
SYNC_COMMIT_PREFIX = "Auto-sync"

# Dispatches per change, the first included, before reporting it as failing.
MAX_ATTEMPTS = 2
# A cancelled site build doesn't use up an attempt -- hugo.yaml's concurrency
# group cancels a queued build when a newer one (e.g. a push) queues behind
# it -- but only this many times per change, so repeated manual cancels stop.
MAX_CANCELLED = 3
# A dispatched run that hasn't appeared after this long counts as failed; one
# that hasn't finished after RUN_FINISH_TIMEOUT is reported (and still followed).
RUN_APPEAR_TIMEOUT = timedelta(minutes=15)
RUN_FINISH_TIMEOUT = timedelta(minutes=60)
# Consecutive check-only failures before they're reported (~30 minutes).
CHECK_ALERT_AFTER = 3
FAILURE_REMIND_AFTER = timedelta(hours=24)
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
    connection, HTTP 5xx, rate limiting -- on a GET (every lookup) is marked
    check-only, so a brief outage is reported only if it persists. Anything
    else is reported at once: errors that don't fix themselves (401 bad or
    expired token, 403 missing permission, 404 moved or renamed, other 4xx),
    and any error on a POST (a dispatch). Check-only is safe after a dispatch
    because it is saved as pending: the next run reads the real result.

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


def now() -> datetime:
    return datetime.now(timezone.utc)


def iso(t: datetime) -> str:
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_time(value: str) -> datetime:
    t = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return t if t.tzinfo else t.replace(tzinfo=timezone.utc)


def commit_time(commit: dict) -> datetime:
    return parse_time(commit["commit"]["committer"]["date"])


def ago(t: datetime) -> str:
    # Always minutes: failure messages are compared ignoring numbers, so a
    # change of unit would make a repeat look like a new failure.
    return f"{int((now() - t).total_seconds() // 60)} min"


class GitHub:
    """GitHub calls, with the token. Only a dry run may read without one
    (anonymously); in a dry run, dispatch only prints."""

    def __init__(self, dry_run: bool):
        self.dry_run = dry_run
        self.token = secret("gamedata-watch.token", "GAMEDATA_WATCH_TOKEN_FILE")

    def require_token(self) -> str:
        if not self.token:
            raise WatchError("no GitHub token -- expected /etc/credstore/gamedata-watch.token "
                             "(or GAMEDATA_WATCH_TOKEN_FILE when running by hand)")
        return self.token

    def get(self, endpoint: str, /, **params):
        q = f"?{urllib.parse.urlencode(params)}" if params else ""
        if not self.dry_run:
            self.require_token()
        _, body = request("GET", f"{API}{endpoint}{q}", self.token)
        return body

    def latest_commit(self, repo: str, ref: str, path: str | None = None) -> dict:
        """The newest commit on `ref` (touching `path`, if given)."""
        if path is None:
            return self.get(f"/repos/{repo}/commits/{ref}")
        commits = self.get(f"/repos/{repo}/commits", sha=ref, path=path, per_page=1)
        if not commits:
            raise WatchError(f"no commits found for {repo}:{path} -- has the folder moved?")
        return commits[0]

    def submodule(self, repo: str, ref: str, path: str) -> str:
        """The commit a submodule points at."""
        contents = self.get(f"/repos/{repo}/contents/{path}", ref=ref)
        if contents.get("type") != "submodule":
            raise WatchError(f"{repo}:{path} isn't a submodule (type {contents.get('type')!r})")
        return contents["sha"]

    def dispatch(self, repo: str, workflow: str, ref: str, inputs: dict | None = None) -> None:
        body = {"ref": ref, **({"inputs": inputs} if inputs else {})}
        if self.dry_run:
            print(f"[dry run] would dispatch {workflow} on {repo}@{ref}"
                  + (f" with {inputs}" if inputs else ""))
            return
        url = f"{API}/repos/{repo}/actions/workflows/{workflow}/dispatches"
        status, _ = request("POST", url, self.require_token(), body)
        if status != 204:
            raise WatchError(f"dispatching {workflow} on {repo} returned HTTP {status}, expected 204")
        print(f"Dispatched {workflow} on {repo}@{ref}" + (f" with {inputs}" if inputs else ""))

    def runs(self, repo: str, workflow: str | None = None, **params) -> list:
        endpoint = (f"/repos/{repo}/actions/workflows/{workflow}/runs" if workflow
                    else f"/repos/{repo}/actions/runs")
        return self.get(endpoint, **params).get("workflow_runs") or []

    def run(self, repo: str, run_id: int) -> dict:
        return self.get(f"/repos/{repo}/actions/runs/{run_id}")


def follow_run(gh: GitHub, repo: str, workflow: str, ref: str, pending: dict) -> tuple[str, dict | None]:
    """The state of a pending dispatch's run: ("running" | "success" |
    "failed", run). The run is the oldest workflow_dispatch run of the
    workflow created since the dispatch; its id is stored in `pending` once
    found. Raises (keeping it pending) if it runs for too long."""
    if pending.get("run"):
        run = gh.run(repo, pending["run"])
    else:
        runs = gh.runs(repo, workflow, event="workflow_dispatch", branch=ref,
                       created=f">={pending['since']}", per_page=10)
        if not runs:
            if now() - parse_time(pending["since"]) > RUN_APPEAR_TIMEOUT:
                print(f"No run of {workflow} appeared within "
                      f"{int(RUN_APPEAR_TIMEOUT.total_seconds() // 60)} minutes of the dispatch.")
                return "failed", None
            return "running", None
        run = min(runs, key=lambda r: r["created_at"])
        pending["run"] = run["id"]
    if run["status"] != "completed":
        if now() - parse_time(run["created_at"]) > RUN_FINISH_TIMEOUT:
            raise WatchError(f"{workflow} run still {run['status']} after "
                             f"{ago(parse_time(run['created_at']))}: {run['html_url']}")
        return "running", run
    return ("success" if run["conclusion"] == "success" else "failed"), run


def run_link(run: dict | None) -> str:
    if not run:
        return "*(no run appeared)*"
    return f"[{run.get('conclusion') or run['status']}]({run['html_url']})"


# ---------------------------------------------------------------- state

def state_dir() -> Path:
    return Path(os.environ.get("STATE_DIRECTORY")
                or Path.home() / ".local" / "state" / "gamedata-watch")


def write_json(path: Path, data) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=2) + "\n")
    tmp.replace(path)


def load_state(path: Path) -> dict:
    state = json.loads(path.read_text()) if path.is_file() else {}
    if state and not any(k in state for k in ("gamedata", "images", "site")):
        # Before the image and site watches: {"commits": ..., "pending": ...},
        # or (first version) the commit ids alone.
        state = {"gamedata": state if "commits" in state else {"commits": state}}
    for name in ("gamedata", "images", "site"):
        state.setdefault(name, {})
    return state


# ---------------------------------------------------------------- watches

class Context:
    def __init__(self, args, discord: Discord):
        self.dry_run = args.dry_run
        self.discord = discord
        self.gh = GitHub(args.dry_run)
        self.state_file = state_dir() / "state.json"
        self.state = load_state(self.state_file)

    def save(self) -> None:
        if not self.dry_run:
            write_json(self.state_file, self.state)


def awaiting_run(st: dict) -> bool:
    """A dispatch made here whose run hasn't been seen yet (so it can't show
    up as queued in the repo yet)."""
    pending = st.get("pending")
    return bool(pending and not pending.get("gave_up") and not pending.get("run"))


class SyncWatch:
    """An upstream repo whose changes are copied into ArknightsGuideAssets by
    a workflow there. Subclasses decide when a change is ready to sync."""
    name = label = upstream = branch = workflow = ""
    paths: list = []

    def detect(self, ctx: Context, st: dict) -> tuple[list, dict] | None:
        """(changed paths, all watched paths' new commit ids) when a sync is
        due, else None."""
        raise NotImplementedError

    def first_run(self, ctx: Context, st: dict) -> None:
        raise NotImplementedError

    def links(self, commits: dict) -> str:
        return "\n".join(f"`{p}` → [`{c[:7]}`](https://github.com/{self.upstream}/commit/{c})"
                         for p, c in commits.items())

    def tick(self, ctx: Context) -> bool:
        """One check. True if nothing is left pending."""
        st = ctx.state[self.name]
        if "commits" not in st:
            self.first_run(ctx, st)
            if ctx.dry_run and "STATE_DIRECTORY" not in os.environ:
                print(f"[dry run] no state in {state_dir()} -- to compare with the service's, run\n"
                      "  sudo STATE_DIRECTORY=/var/lib/private/gamedata-watch python3 "
                      f"{sys.argv[0]} --dry-run")
            return True

        # The last dispatch, if any.
        pending = st.get("pending")
        status = None
        if pending and not pending.get("gave_up"):
            status, run = follow_run(ctx.gh, ASSETS, self.workflow, ASSETS_REF, pending)
            if status == "success":
                del st["pending"]
                self.report_done(ctx, pending, run)
            elif status == "failed" and pending["attempts"] >= MAX_ATTEMPTS:
                pending["gave_up"] = True
                pending["last_run"] = run and run["html_url"]
                ctx.save()
                self.give_up(pending)
        elif pending:
            # Given up: clears when any run since the first dispatch succeeds.
            runs = ctx.gh.runs(ASSETS, self.workflow, branch=ASSETS_REF,
                               created=f">={pending.get('first_since', pending['since'])}", per_page=1)
            if runs and runs[0]["conclusion"] == "success":
                del st["pending"]
                self.report_done(ctx, pending, runs[0], later=True)
            elif runs and runs[0]["status"] != "completed":
                status = "running"

        ready = self.detect(ctx, st)
        if ready:
            if status == "running":
                print(f"{self.label}: upstream changed again, but the last {self.workflow} run "
                      "is still going; dispatching after it finishes.")
                return False
            changed, commits = ready
            self.start(ctx, st, changed, commits, attempt=1)
        elif "pending" in st and status == "failed":
            p = st["pending"]
            print(f"{self.label}: the {self.workflow} run failed; retrying "
                  f"(attempt {p['attempts'] + 1} of {MAX_ATTEMPTS}).")
            self.start(ctx, st, p["changed"], None, p["attempts"] + 1, p)
        elif "pending" in st and st["pending"].get("gave_up") and status != "running":
            self.give_up(st["pending"])
        return "pending" not in st

    def start(self, ctx: Context, st: dict, changed: list, commits: dict | None,
              attempt: int, previous: dict | None = None) -> None:
        since = now() - timedelta(seconds=30)  # allow for clock skew
        ctx.gh.dispatch(ASSETS, self.workflow, ASSETS_REF)
        shown = {p: commits[p] for p in changed} if commits else previous.get("commits", {})
        st["pending"] = {"since": iso(since),
                         "first_since": previous.get("first_since", previous["since"]) if previous else iso(since),
                         "attempts": attempt, "changed": changed, "commits": shown, "run": None}
        if commits:
            st["commits"] = commits
            st.pop("update", None)
        ctx.save()  # before anything else can fail: never dispatch twice
        title = (f"New {self.label} upstream" if attempt == 1
                 else f"Retrying {self.label} sync (attempt {attempt} of {MAX_ATTEMPTS})")
        ctx.discord.send(title, self.links(shown), COLOUR_INFO,
                         [("Sync", f"`{self.workflow}` dispatched — result to follow")])

    def report_done(self, ctx: Context, pending: dict, run: dict, later: bool = False) -> None:
        try:
            commit = self.pushed_commit(ctx, run)
        except WatchError as e:
            print(f"WARNING: couldn't look up the sync's commit: {e}", file=sys.stderr)
            commit = False
        if commit is False:
            result, colour = "Run succeeded (couldn't look up its commit).", COLOUR_OK
        elif commit:
            result = (f"Synced: [`{commit['sha'][:7]}`]({commit['html_url']}). Processing "
                      "workflows and the site update follow.")
            colour = COLOUR_OK
        else:
            result = "Run succeeded but committed nothing (the synced files were already up to date)."
            colour = COLOUR_WARN
        print(f"{self.label}: {run['html_url']} succeeded. {result}")
        ctx.discord.send(f"{self.label[0].upper()}{self.label[1:]} sync finished",
                         self.links(pending.get("commits") or {}), colour,
                         [("Sync run", run_link(run) + (" (a later run)" if later else "")),
                          ("Result", result)])

    def pushed_commit(self, ctx: Context, run: dict) -> dict | None:
        """The sync commit the run pushed, if any: by message, within the run's time."""
        commits = ctx.gh.get(f"/repos/{ASSETS}/commits", sha=ASSETS_REF,
                             since=run.get("run_started_at") or run["created_at"],
                             until=run["updated_at"], per_page=20)
        for c in commits or []:
            if c["commit"]["message"].startswith(SYNC_COMMIT_PREFIX):
                return c
        return None

    def give_up(self, pending: dict) -> None:
        raise WatchError(
            f"the {self.label} sync for {', '.join(pending['changed'])} failed {pending['attempts']} "
            f"times; not retrying. It clears when any run of {self.workflow} succeeds: dispatch it "
            "by hand, or wait for the weekly run"
            + (f". Last run: {pending['last_run']}" if pending.get("last_run") else ""))


class GamedataWatch(SyncWatch):
    name, label = "gamedata", "game data"
    upstream, branch, paths, workflow = GAMEDATA_UPSTREAM, GAMEDATA_BRANCH, GAMEDATA_PATHS, GAMEDATA_WORKFLOW

    def current(self, ctx: Context) -> dict:
        return {p: ctx.gh.latest_commit(self.upstream, self.branch, p)["sha"] for p in self.paths}

    def first_run(self, ctx: Context, st: dict) -> None:
        st["commits"] = self.current(ctx)
        print(f"{self.label}: first run, recording the current upstream commits.")

    def detect(self, ctx: Context, st: dict):
        current = self.current(ctx)
        changed = [p for p in self.paths if st["commits"].get(p) != current[p]]
        if not changed:
            if ctx.dry_run:
                print(f"{self.label}: no upstream change.")
            return None
        print(f"{self.label}: upstream changed: " + ", ".join(f"{p} {current[p][:7]}" for p in changed))
        return changed, current


class ImagesWatch(SyncWatch):
    name, label = "images", "CN images"
    upstream, branch, paths, workflow = IMAGES_UPSTREAM, IMAGES_BRANCH, IMAGES_PATHS, IMAGES_WORKFLOW

    def folders(self, ctx: Context) -> dict:
        return {p: ctx.gh.latest_commit(self.upstream, self.branch, p)["sha"] for p in self.paths}

    def first_run(self, ctx: Context, st: dict) -> None:
        head = ctx.gh.latest_commit(self.upstream, self.branch)
        st["commits"] = self.folders(ctx)
        st["head"] = head["sha"]
        print(f"{self.label}: first run, recording the current upstream commits.")

    def detect(self, ctx: Context, st: dict):
        head = ctx.gh.latest_commit(self.upstream, self.branch)
        update = st.get("update")
        if head["sha"] != st.get("head"):
            # Only now the folders (four requests). Compared with the commits
            # of the last sync, so `changed` gathers every folder an update in
            # several segments touches.
            current = self.folders(ctx)
            changed = [p for p in self.paths if st["commits"].get(p) != current[p]]
            message = head["commit"]["message"].strip().splitlines()[0]
            st["head"] = head["sha"]
            if changed:
                if not update:
                    print(f"{self.label}: upstream changing ({message}): {', '.join(changed)}; "
                          "syncing once the update is complete.")
                update = st["update"] = {"changed": changed, "commits": current}
            elif not update:
                if ctx.dry_run:
                    print(f"{self.label}: upstream moved ({message}), but not in our folders.")
                return None
            update["head_message"] = message
            update["head_time"] = iso(commit_time(head))
        elif not update:
            if ctx.dry_run:
                print(f"{self.label}: no upstream change.")
            return None

        if UPDATE_DONE_RE.search(update["head_message"]):
            print(f"{self.label}: upstream update complete ({update['head_message']}).")
        elif now() - parse_time(update["head_time"]) >= QUIET_PERIOD:
            print(f"{self.label}: no upstream commit for {ago(parse_time(update['head_time']))} "
                  f"since \"{update['head_message']}\"; taking the update as complete.")
        else:
            if ctx.dry_run:
                print(f"{self.label}: waiting for the upstream update to finish "
                      f"(last: \"{update['head_message']}\", {ago(parse_time(update['head_time']))} ago).")
            return None
        return update["changed"], update["commits"]


class SiteWatch:
    """Moves the site's assets/game_img to ArknightsGuideAssets' newest commit,
    via hugo.yaml, once that repo has settled."""
    name, label = "site", "site update"

    def tick(self, ctx: Context) -> bool:
        st = ctx.state[self.name]
        gh = ctx.gh
        head = gh.latest_commit(ASSETS, ASSETS_REF)
        target = head["sha"]

        pending = st.get("pending")
        if pending and not pending.get("gave_up"):
            status, run = follow_run(gh, SITE, SITE_WORKFLOW, SITE_REF, pending)
            if status == "running":
                return False
            # Read after the run finished: its bot commit moved the pointer.
            pointer = gh.submodule(SITE, SITE_REF, SITE_SUBMODULE)
            if status == "success" and pointer == pending["target"]:
                del st["pending"]
                self.report_done(ctx, pending, run)
            elif pointer == pending["target"] or target != pending["target"]:
                # Failed, but no longer matters: the site reached that commit
                # another way, or a newer assets commit replaces it (handled
                # below like any other).
                print(f"{self.label}: the run for {pending['target'][:7]} didn't succeed, but "
                      + ("the site is on it anyway." if pointer == pending["target"]
                         else f"assets has moved on to {target[:7]}; dropping it."))
                del st["pending"]
            elif run and run["conclusion"] == "cancelled" and pending.get("cancelled", 0) < MAX_CANCELLED:
                print(f"{self.label}: {run['html_url']} was cancelled (a newer build queued in the "
                      "same concurrency group?); dispatching again.")
                self.start(ctx, st, target, pointer, pending["attempts"], pending,
                           cancelled=pending.get("cancelled", 0) + 1)
                return False
            else:
                if status == "success":
                    why = "the run succeeded, but the submodule pointer didn't move (did its bot commit fail to push?)"
                elif run:
                    why = f"the run finished '{run['conclusion']}'"
                else:
                    why = "no run appeared"
                pending["last_run"] = run and run["html_url"]
                if pending["attempts"] < MAX_ATTEMPTS:
                    print(f"{self.label}: {why}; retrying.")
                    self.start(ctx, st, target, pointer, pending["attempts"] + 1, pending)
                    return False
                pending["gave_up"] = True
                pending["why"] = why
                ctx.save()
                self.give_up(pending)
        else:
            pointer = gh.submodule(SITE, SITE_REF, SITE_SUBMODULE)

        pending = st.get("pending")
        if pending:  # given up
            if pointer == pending["target"] or target != pending["target"]:
                del st["pending"]  # done after all, or superseded by a newer commit
            else:
                self.give_up(pending)

        if pointer == target:
            if ctx.dry_run:
                print(f"{self.label}: the site is on the newest assets commit ({target[:7]}).")
            return True

        # Behind. Wait until ArknightsGuideAssets has settled.
        behind = f"{self.label}: assets {target[:7]} is newer than the site's {pointer[:7]}"
        waiting = [name for name in ("gamedata", "images") if awaiting_run(ctx.state[name])]
        if waiting:
            print(f"{behind}; waiting for the {' and '.join(waiting)} sync just dispatched.")
            return True
        if now() - commit_time(head) < SETTLE_TIME:
            print(f"{behind}, but only {ago(commit_time(head))} old; waiting.")
            return True
        active = [r for r in gh.runs(ASSETS, per_page=30) if r["status"] != "completed"]
        stale = [r for r in active if now() - parse_time(r["created_at"]) > STALE_RUN]
        fresh = [r for r in active if r not in stale]
        self.report_stale(ctx, st, stale)
        if fresh:
            print(f"{behind}; waiting for " + ", ".join(f"{r['name']} ({r['status']})" for r in fresh) + ".")
            return True

        print(f"{behind}; updating the site.")
        self.start(ctx, st, target, pointer, 1)
        return False

    def start(self, ctx: Context, st: dict, target: str, pointer: str, attempt: int,
              previous: dict | None = None, cancelled: int = 0) -> None:
        since = now() - timedelta(seconds=30)  # allow for clock skew
        ctx.gh.dispatch(SITE, SITE_WORKFLOW, SITE_REF, {"assets_ref": target})
        st["pending"] = {"since": iso(since), "attempts": attempt, "target": target,
                         "from": previous["from"] if previous else pointer, "run": None}
        if cancelled:
            st["pending"]["cancelled"] = cancelled
        ctx.save()  # before anything else can fail: never dispatch twice
        if attempt > 1 and not cancelled:
            ctx.discord.send(f"Retrying site update (attempt {attempt} of {MAX_ATTEMPTS})",
                             self.changes(st["pending"]), COLOUR_INFO,
                             [("Previous run", previous.get("last_run") or "*(none appeared)*")])

    def changes(self, pending: dict) -> str:
        a, b = pending["from"], pending["target"]
        return (f"`{SITE_SUBMODULE}` → [`{b[:7]}`](https://github.com/{ASSETS}/commit/{b}) "
                f"([changes since `{a[:7]}`](https://github.com/{ASSETS}/compare/{a}...{b}))")

    def report_done(self, ctx: Context, pending: dict, run: dict) -> None:
        print(f"{self.label}: {run['html_url']} succeeded; the site is on assets {pending['target'][:7]}.")
        ctx.discord.send("Site updated", self.changes(pending), COLOUR_OK,
                         [("Build and deploy", run_link(run))])

    def give_up(self, pending: dict) -> None:
        raise WatchError(
            f"updating the site to assets {pending['target'][:7]} failed {pending['attempts']} times "
            f"({pending.get('why')}); not retrying. It clears when the site's {SITE_SUBMODULE} "
            "reaches that commit, or when a newer assets commit arrives (which is tried afresh)"
            + (f". Last run: {pending['last_run']}" if pending.get("last_run") else ""))

    def report_stale(self, ctx: Context, st: dict, stale: list) -> None:
        """Runs taken to be stuck: reported once each, then ignored."""
        reported = [i for i in st.get("stale_reported", []) if i in {r["id"] for r in stale}]
        for r in stale:
            if r["id"] not in reported:
                took = ago(parse_time(r["created_at"]))
                print(f"WARNING: {ASSETS} run {r['html_url']} has been {r['status']} for {took}; "
                      "not waiting for it.", file=sys.stderr)
                ctx.discord.send("Assets workflow run looks stuck",
                                 f"[{r['name']}]({r['html_url']}) has been {r['status']} for {took}. "
                                 "Site updates no longer wait for it; cancel it if it's stuck.", COLOUR_WARN)
                reported.append(r["id"])
        if reported:
            st["stale_reported"] = reported
        else:
            st.pop("stale_reported", None)


# ---------------------------------------------------------------- token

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


def check_token(ctx: Context) -> bool:
    """Once a day: one request with the token, so an expired or revoked token
    is reported within a day even when there's nothing to do, and a warning
    is posted as its expiry date approaches. State in token.json."""
    if ctx.dry_run:
        return True
    path = state_dir() / "token.json"
    record = json.loads(path.read_text()) if path.is_file() else {}
    t = now()
    if record.get("checked") and t - datetime.fromisoformat(record["checked"]) < TOKEN_CHECK_EVERY:
        return True

    headers = {}
    request("GET", f"{API}/repos/{ASSETS}", ctx.gh.require_token(), response_headers=headers)  # 401 if expired
    raw = headers.get("github-authentication-token-expiration")
    expiry = parse_expiry(raw) if raw else None
    if raw and not expiry:
        print(f"WARNING: couldn't read the token's expiry date: {raw!r}", file=sys.stderr)
    if (expiry and expiry.isoformat()) != record.get("expiry"):
        record = {"expiry": expiry and expiry.isoformat(), "warned": []}  # new or renewed token

    if expiry:
        days_left = (expiry - t).total_seconds() / 86400
        due = [d for d in TOKEN_WARN_DAYS if days_left <= d and d not in record["warned"]]
        if due:
            when = expiry.strftime("%Y-%m-%d %H:%M UTC")
            print(f"Token expires {when} ({days_left:.1f} days).")
            ctx.discord.send("GitHub token expiring soon",
                             f"The gamedata-watch token expires **{when}** (in {max(days_left, 0):.0f} "
                             f"day{'s' if round(days_left) != 1 else ''}). Regenerate it (Settings → Developer "
                             f"settings → Fine-grained tokens → Regenerate) and replace "
                             f"`/etc/credstore/gamedata-watch.token`.", COLOUR_WARN)
            record["warned"] += due
    record["checked"] = t.isoformat()
    write_json(path, record)
    return True


# ---------------------------------------------------------------- failures

# Failure notifications, tracked per watch in failure.json:
#  - a check-only error is reported once it has happened CHECK_ALERT_AFTER
#    runs in a row (counting any failure of that watch), anything else at once;
#  - once reported, the same failure (ignoring numbers) is repeated only once
#    a day;
#  - the watch's first clean run with nothing pending clears its record,
#    posting "recovered" only if something had been reported.

def failure_key(message: str) -> str:
    """Two failures are 'the same' if they differ only in numbers (run ids,
    rate-limit reset times, ...)."""
    return re.sub(r"\d+", "#", message.strip().splitlines()[-1] if message.strip() else "")


def load_failures() -> dict:
    path = state_dir() / "failure.json"
    records = json.loads(path.read_text()) if path.is_file() else {}
    return {"gamedata": records} if "key" in records else records  # before per-watch records


def save_failures(records: dict) -> None:
    path = state_dir() / "failure.json"
    if records:
        write_json(path, records)
    elif path.is_file():
        path.unlink()


def report_failure(discord: Discord, watch: str, title: str, message: str, check_only: bool,
                   dry_run: bool) -> None:
    records = load_failures()
    last = records.get(watch)
    t = now()
    key = failure_key(message)
    record = {"key": key, "since": last["since"] if last else t.isoformat(),
              "count": (last.get("count", 1) if last else 0) + 1,
              "notified": last.get("notified") if last else None}

    if check_only and not record["notified"] and record["count"] < CHECK_ALERT_AFTER:
        print(f"({watch}: check failure {record['count']} of {CHECK_ALERT_AFTER} in a row before alerting)",
              file=sys.stderr)
    elif (record["notified"] and last.get("key") == key
          and t - datetime.fromisoformat(record["notified"]) < FAILURE_REMIND_AFTER):
        print(f"({watch}: same failure as already reported; not notifying again yet)", file=sys.stderr)
    else:
        repeat = record["notified"] and last.get("key") == key
        discord.send(f"{title} (still failing)" if repeat else title,
                     f"```\n{message[-3800:]}\n```", COLOUR_FAIL)
        record["notified"] = t.isoformat()
    if not dry_run:
        records[watch] = record
        save_failures(records)


def report_recovery(discord: Discord, watch: str, label: str) -> None:
    records = load_failures()
    record = records.pop(watch, None)
    if record is None:
        return
    save_failures(records)
    if record.get("notified"):
        print(f"{label}: recovered from the earlier failure.")
        discord.send(f"gamedata-watch recovered: {label}",
                     f"Running normally again (failing since {record.get('since', '?')[:16]} UTC).", COLOUR_OK)


# ---------------------------------------------------------------- main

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

    ctx = Context(args, discord)
    # In this order: the site watch looks at what the syncs just dispatched.
    watches = [GamedataWatch(), ImagesWatch(), SiteWatch()]
    checks = [(w.name, w.label, w.tick) for w in watches] + [("token", "GitHub token", check_token)]
    failed = False
    for name, label, tick in checks:
        try:
            try:
                settled = tick(ctx)
            finally:
                ctx.save()  # keep what was learnt before a failure (a run id, a new head)
        except WatchError as e:
            failed = True
            print(f"ERROR ({label}): {e}", file=sys.stderr)
            report_failure(discord, name, f"gamedata-watch failed: {label}", str(e), e.check, args.dry_run)
            continue
        except Exception:
            failed = True
            tb = traceback.format_exc()
            print(tb, file=sys.stderr)
            report_failure(discord, name, f"gamedata-watch crashed: {label}", tb, False, args.dry_run)
            continue
        if settled and not args.dry_run:
            report_recovery(discord, name, label)
    if args.dry_run:
        print("[dry run] state not saved")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
