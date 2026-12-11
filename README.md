# ICAUtilities

Small tools that keep Iron Carrot Archives' data pipeline moving, run outside
GitHub Actions (on the home server).

## gamedata-watch

Runs every 10 minutes and keeps game data moving from upstream to the site.
Three independent watches:

- **Game data:** new commits to ArknightsAssets/ArknightsGamedata's EN/CN/JP
  `gamedata/excel` folders → dispatches `sparse_sync_jsons.yml` in
  ArknightsGuideAssets.
- **CN images:** new commits to the four image folders on
  ArknightsAssets/ArknightsAssets2's `cn` branch → once the upstream update is
  complete, dispatches `sparse_sync.yml`. Upstream publishes a client update in
  segments over up to ~4 hours; it's complete at its `segment hot_update_list`
  (or final `N/N`) commit, or after two hours with no new commit. Only the
  branch's newest commit is checked each time; the folders only when it moved.
- **Site:** when ArknightsGuideAssets' newest commit differs from
  IronCarrotArchives' `assets/game_img` submodule pointer, the commit is at
  least 5 minutes old and nothing is queued or running in ArknightsGuideAssets,
  dispatches IronCarrotArchives' `hugo.yaml` with `assets_ref` set to that
  commit. That run moves the pointer (in its bot commit) and builds and deploys
  the site. One batch of syncs and processing runs gives one site update. Runs
  still going after an hour are taken to be stuck: reported once, then not
  waited for.

Nothing waits inside a check: a dispatch is recorded as pending, and later
checks read its run's result. Both sync workflows keep a weekly cron as a
backstop in case this box is down, and Dependabot (with a 1-day cooldown)
opens a submodule PR on IronCarrotArchives if the site falls more than a day
behind.

All GitHub requests use a TacticalBreakfast token that exists only in a
root-owned file on the server (about 6 requests a check). The service runs as
a systemd `DynamicUser`, so it never sees any real account's git/gh
configuration.

The journal (`journalctl -u gamedata-watch`) is quiet unless something
happened: upstream changes, dispatches, run results and errors.

### Discord notifications (optional)

With a webhook configured, it posts:

- **New game data upstream** / **New CN images upstream**: the changed
  folders, when the sync is dispatched
- **Game data sync finished** / **CN images sync finished**: the run's result
  and the commit it pushed (yellow if the run committed nothing), on the next
  check after the run ends
- **Site updated**: the assets commit the site now uses, with a link to the
  changes since the previous one and to the build
- **Retrying ...**: a failed run is dispatched once more
- **Assets workflow run looks stuck**: an ArknightsGuideAssets run queued or
  running for over an hour (once per run)
- **gamedata-watch failed / crashed: *watch***: at once for a failed dispatch,
  a run that failed twice, or an error that won't fix itself (401 bad/expired
  token, 403 missing permission, 404 moved or renamed). Brief outages while
  checking -- a timeout, dropped connection, GitHub 5xx or rate limit -- are
  reported only after 3 checks in a row (~30 minutes). The same failure
  repeating is reported once, then once a day (**still failing**). Each watch
  is tracked separately, and one failing doesn't stop the others.
- **GitHub token expiring soon**: 14, 3 and 1 days before the token expires.
- **recovered**: the first clean check of that watch after a reported failure,
  once nothing is pending.

A dispatch stays pending until its run succeeds. After two failed attempts it
stops dispatching and reports it as failing. A sync clears when any run of its
workflow succeeds -- one you dispatch by hand, or the weekly backstop. A site
update clears when the site's pointer reaches that commit, or when a newer
assets commit arrives (which is tried afresh, without an alert). A cancelled
site build -- `hugo.yaml`'s concurrency group cancels a queued build when
another queues behind it, e.g. after a push -- is dispatched again without
counting as a failed attempt, up to 3 times.

Each message can @-mention one user (`DISCORD_PING_USER`). Mentions are
locked to that user, so text such as `@everyone` in an error never pings.

### Token

Create it while signed in as TacticalBreakfast: Settings → Developer settings →
Fine-grained tokens.

- Resource owner: TacticalBreakfast
- Repository access: `ArknightsGuideAssets` and `IronCarrotArchives`
- Permissions: Contents → Read, Actions → Read and write (Metadata: read is
  added automatically)
- Expiration: set one. The script checks the token once a day and posts a
  Discord warning 14, 3 and 1 days before it expires, and an alert if it has
  expired or been revoked. The weekly backstop keeps data flowing meanwhile.
  Renewing: the token's page → Regenerate, then replace the file below.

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
journalctl -u gamedata-watch -n 20             # should say "first run, recording ..."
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

To test a sync end to end, edit `/var/lib/private/gamedata-watch/state.json`
(as root), change one commit id under `gamedata` → `commits` (or `images` →
`commits` and `images` → `head`), and start the service again: it should
report the change and dispatch the sync ("Sparse Checkout and Sync JSONs" or
"Sparse Checkout and Sync"); a later check reports the result. The sync will
usually commit nothing, as the data is already current. An image change
dispatches at once only if the upstream branch's newest commit is a completed
update (it usually is); otherwise it waits up to two hours.

The site watch has no state to edit: it compares the two repositories, so it
acts on the next real assets commit. To test it sooner, dispatch "Build and
deploy" by hand with `assets_ref` set to ArknightsGuideAssets' newest commit
id -- the watch's own dispatch does exactly that.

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

If a sync workflow's sparse-checkout folders change, update `GAMEDATA_PATHS`
or `IMAGES_PATHS` in the script to match.

`state.json` from before the image and site watches is converted
automatically on the first run of the new version; the image watch's first run
only records the current upstream commits.
