# ICAUtilities

Small tools that keep Iron Carrot Archives' data pipeline moving, run outside
GitHub Actions (on the home server).

## gamedata-watch

Polls ArknightsAssets/ArknightsGamedata every 10 minutes for new commits to
the EN/CN/JP `gamedata/excel` folders and, when one appears, dispatches
`sparse_sync_jsons.yml` in ArknightsGuideAssets, waits for the run and reports
the result. That workflow keeps a weekly cron as a backstop in case this box is
down.

Upstream reads are anonymous (public repo). The dispatch and the run/commit
lookups use a TacticalBreakfast token that exists only in a root-owned file on
the server. The service runs as a systemd `DynamicUser`, so it never sees any
real account's git/gh configuration.

The journal (`journalctl -u gamedata-watch`) is quiet unless something
happened: upstream changes, dispatches, run results and errors.

### Discord notifications (optional)

With a webhook configured, it posts:

- **New game data upstream**: the changed folders, with the sync run started
- **Game data sync finished**: the run's result and the commit it pushed
  (yellow if the run committed nothing)
- **Retrying game data sync**: a failed sync run is dispatched once more on the
  next check
- **gamedata-watch failed / crashed**: at once for a failed dispatch, a sync
  run that failed, or an error that won't fix itself (401 bad/expired token,
  403 missing permission, 404 moved or renamed). Brief outages while checking
  -- a timeout, dropped connection, GitHub 5xx or rate limit -- are reported
  only after 3 checks in a row (~30 minutes). The same failure repeating is
  reported once, then once a day (**still failing**).
- **GitHub token expiring soon**: 14, 3 and 1 days before the token expires.
- **recovered**: the first clean check after a reported failure, once nothing
  is pending.

A sync stays pending until a run of the workflow succeeds. After two failed
attempts it stops dispatching and reports it as failing; it clears when any
run succeeds -- one you dispatch by hand, or the weekly backstop.

Each message can @-mention one user (`DISCORD_PING_USER`). Mentions are
locked to that user, so text such as `@everyone` in an error never pings.

### Token

Create it while signed in as TacticalBreakfast: Settings → Developer settings →
Fine-grained tokens.

- Resource owner: TacticalBreakfast
- Repository access: only `ArknightsGuideAssets`
- Permissions: Actions → Read and write (Metadata: read is added automatically)
- Expiration: set one. The script checks the token once a day and posts a
  Discord warning 14, 3 and 1 days before it expires, and an alert if it has
  expired or been revoked. The weekly backstop keeps data flowing meanwhile.
  Renewing: the token's page → Regenerate, then replace the file below.
- Phase 2 (updating the site's submodule) will need the same permission on
  `IronCarrotArchives` too; a token's repositories can be edited later without
  changing its value.

### Install (Ubuntu, needs only the stock `python3`)

This repo is public, so clone it on the server anonymously (no GitHub login
needed, which keeps credentials off the box):
`git clone https://github.com/TacticalBreakfast/ICAUtilities.git`, then `git pull`
to update. From the clone:

```bash
sudo install -D -m 755 gamedata-watch/gamedata-watch.py /opt/gamedata-watch/gamedata-watch.py
sudo install -m 644 gamedata-watch/gamedata-watch.service gamedata-watch/gamedata-watch.timer /etc/systemd/system/

# Secrets live in systemd's credential store, root-only.
sudo install -d -m 700 /etc/credstore
sudo sh -c 'umask 077; cat > /etc/credstore/gamedata-watch.token'   # paste the token, Enter, Ctrl-D

sudo systemctl daemon-reload
sudo systemctl start gamedata-watch.service    # first run: records the current commits only
journalctl -u gamedata-watch -n 20             # should say "First run: ..."
sudo systemctl enable --now gamedata-watch.timer
```

To add Discord (any time; the next run picks it up):

```bash
# Channel → Edit Channel → Integrations → Webhooks → New Webhook → Copy Webhook URL
sudo sh -c 'umask 077; cat > /etc/credstore/gamedata-watch.discord_webhook'   # paste the URL, Enter, Ctrl-D

# Optional ping: Discord Developer Mode → right-click your name → Copy User ID
sudo install -d -m 755 /etc/gamedata-watch
sudo install -m 644 gamedata-watch/gamedata-watch.env.example /etc/gamedata-watch/gamedata-watch.env
sudoedit /etc/gamedata-watch/gamedata-watch.env                                # set DISCORD_PING_USER=

# Send a test message
sudo GAMEDATA_WATCH_DISCORD_WEBHOOK_FILE=/etc/credstore/gamedata-watch.discord_webhook \
     DISCORD_PING_USER="$(sed -n 's/^DISCORD_PING_USER=//p' /etc/gamedata-watch/gamedata-watch.env)" \
     python3 /opt/gamedata-watch/gamedata-watch.py --test-notify
```

To test the dispatch end to end, edit `/var/lib/private/gamedata-watch/state.json`
(as root), change one commit id, and start the service again: it should report
the change, a new run of "Sparse Checkout and Sync JSONs" should appear, and
(with Discord set up) both messages should arrive. Its sync will usually
commit nothing, as the data is already current.

To see what the service would do next, without changing anything:

```bash
sudo STATE_DIRECTORY=/var/lib/private/gamedata-watch python3 /opt/gamedata-watch/gamedata-watch.py --dry-run
```

It needs the service's state directory (root-only, hence `sudo`); without it, a
dry run has no state to compare against and always reports a first run.

### Operating

```bash
systemctl list-timers gamedata-watch.timer   # next/last run
journalctl -u gamedata-watch -f              # follow the log
sudo systemctl disable --now gamedata-watch.timer   # stop it
```

Updating: re-run the `install` lines for the changed files, then
`sudo systemctl daemon-reload` if a unit file changed.

Replacing the token or webhook: overwrite its file in `/etc/credstore/` the
same way; the next run picks it up. Removing the webhook file turns Discord off.

If the sync workflow's sparse-checkout folders change, update `PATHS` in the
script to match.
