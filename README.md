# ICAUtilities

Small tools that keep Iron Carrot Archives' data pipeline moving, run outside
GitHub Actions (on the home server).

## gamedata-watch

Polls ArknightsAssets/ArknightsGamedata every 10 minutes for new commits to
the EN/CN/JP `gamedata/excel` folders and, when one appears, dispatches
`sparse_sync_jsons.yml` in ArknightsGuideAssets. That workflow keeps a weekly
cron as a backstop in case this box is down.

Reads are anonymous (public repo). The only authenticated call is the
dispatch, made with a TacticalBreakfast token that exists only in a root-owned
file on the server. The service runs as a systemd `DynamicUser`, so it never
sees any real account's git/gh configuration.

### Token

Create it while signed in as TacticalBreakfast: Settings → Developer settings →
Fine-grained tokens.

- Resource owner: TacticalBreakfast
- Repository access: only `ArknightsGuideAssets`
- Permissions: Actions → Read and write (Metadata: read is added automatically)
- Expiration: set one and note the renewal date. An expired token shows as
  HTTP 401 in the log; the weekly backstop keeps data flowing meanwhile.

### Install (Ubuntu, needs only the stock `python3`)

This repo is public, so clone it on the server anonymously (no GitHub login
needed, which keeps credentials off the box):
`git clone https://github.com/TacticalBreakfast/ICAUtilities.git`, then `git pull`
to update. From the clone:

```bash
sudo install -D -m 755 gamedata-watch/gamedata-watch.py /opt/gamedata-watch/gamedata-watch.py
sudo install -m 644 gamedata-watch/gamedata-watch.service gamedata-watch/gamedata-watch.timer /etc/systemd/system/

sudo install -d -m 700 /etc/gamedata-watch
sudo sh -c 'umask 077; cat > /etc/gamedata-watch/token'   # paste the token, Enter, Ctrl-D

sudo systemctl daemon-reload
sudo systemctl start gamedata-watch.service    # first run: records the current commits only
journalctl -u gamedata-watch -n 20             # should say "First run: ..."
sudo systemctl enable --now gamedata-watch.timer
```

To test the dispatch end to end, edit `/var/lib/private/gamedata-watch/state.json`
(as root), change one commit id, and start the service again: it should report
the change and a new run of "Sparse Checkout and Sync JSONs" should appear.

### Operating

```bash
systemctl list-timers gamedata-watch.timer   # next/last run
journalctl -u gamedata-watch -f              # follow the log
sudo systemctl disable --now gamedata-watch.timer   # stop it
```

Updating: re-run the `install` lines for the changed files, then
`sudo systemctl daemon-reload` if a unit file changed.

Replacing the token: overwrite `/etc/gamedata-watch/token` the same way; the
next run picks it up.

If the sync workflow's sparse-checkout folders change, update `PATHS` in the
script to match.
