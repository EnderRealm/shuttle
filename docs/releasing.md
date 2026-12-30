# Releasing shuttle

Releases are built by [GoReleaser](https://goreleaser.com). Cutting one is a single
action: **push a `vX.Y.Z` tag**.

```sh
git tag v1.2.0
git push origin v1.2.0
```

The `Release` workflow (`.github/workflows/release.yml`) fires on any `v*` tag and runs
`go test ./...` first: a failing test fails the job and publishes nothing. The suite needs
weft's `docs/service-v2` fixtures and warp's `tests/fixtures/book-v1`, so the job checks weft
and warp out beside shuttle, each at its default-branch HEAD as of the tag build; a local run
reads the HEAD of the local weft and warp checkouts instead, whatever those have checked out.
There is no pin. weft and warp are private, so those checkouts take the `WEFT_READ_TOKEN`
secret, a read-only credential on `EnderRealm/weft` and `EnderRealm/warp`.

Then `scripts/release-manifest.sh` writes the manifest the release publishes: the tracked
`release/manifest.json` with `min_client_build` added, the commit count of the weft checkout the
tests ran against. It goes to `release/generated/manifest.json`, which git ignores, because
GoReleaser refuses a dirty tree. The script refuses a shallow weft checkout, whose count would be
wrong, so the job checks weft out with its whole history. The same count reaches the build as
`MIN_CLIENT_BUILD`. Last, the job runs `goreleaser release --clean`, which:

1. Builds `shuttle` for darwin/arm64 with `CGO_ENABLED=1`. The tag drives `shuttle
   version`, and `host_build` on `/v2/service`, through `-X
   shuttle/internal/version.Current={{ .Tag }}`, and `MIN_CLIENT_BUILD` is stamped beside it
   as `version.MinClientBuild`. Without that variable the build fails.
2. Checks the built binary with `scripts/verify-release-binary.sh`, before anything is
   archived.
3. Builds `shuttle_<version>_darwin_arm64.tar.gz`, and a `checksums.txt` covering it and
   `release/generated/manifest.json`. Without that file the release fails.
4. Publishes a GitHub Release with those assets and a GitHub-native changelog.

The workflow can also be dispatched by hand (`gh workflow run release.yml --ref main`). A
dispatched run on a branch checks out, runs the tests and generates the manifest, and skips
GoReleaser, which runs only on a `v*` tag: it is how to check both on the release runner without
publishing.

Config lives in [`.goreleaser.yml`](../.goreleaser.yml). Validate a change locally before
pushing a tag:

```sh
goreleaser check
MIN_CLIENT_BUILD=$(sh scripts/release-manifest.sh ../weft)
export MIN_CLIENT_BUILD
goreleaser release --snapshot --clean --skip=publish   # full dry-run into ./dist
```

## cgo is required

`internal/reap/procpath_darwin.go` is `//go:build cgo`: it reaches libproc's `proc_pidpath`,
which is how an agent user's kill tells the launchd services that respawn in the user's session
from a survivor. `CGO_ENABLED=0` builds cleanly and silently selects `procpath_other.go`, which
reads no exec path, so no process is exempt, an agent user whose services launchd respawns is
never established empty, and its segment and reservation stay held. loom's recipe, cross-compiled
from ubuntu with cgo off, would ship exactly that. So the release is built on a macOS runner,
for one target, and two things fail rather than ship a no-cgo binary:

- The build sets the `release` tag, and `internal/reap/release_nocgo.go` (`release && !cgo`)
  does not compile.
- `scripts/verify-release-binary.sh` reads `CGO_ENABLED=1` out of the built binary's build
  info, whatever the config said, and aborts the release before anything is published.

## Version numbering

Versioning follows [SemVer](https://semver.org). The updater moves a host forward only: a
lower tag is never installed, because a ledger a newer release migrated is one the older
binary refuses. The workflow needs two secrets: the built-in `GITHUB_TOKEN` and
`WEFT_READ_TOKEN`.

## The release's compatibility rule

The published `manifest.json` is what a release says it needs of the host.

- **`min_worker_version`** is the oldest `weft-worker` the release runs against. Set it in
  `release/manifest.json`, in the commit you tag. The updater
  reads it before it pauses anything, holds it to what `weft.worker_bin` probes as (the
  version in `worker_version`, `weft-worker 0.2.0 (weft@dev)`), and refuses a release asking
  for a newer worker, at every poll, until the worker is updated. A worker it cannot probe is
  refused the same way.
- **`min_client_build`** is the oldest Weft client build the release serves. Nobody sets it: the
  release workflow does, as above. The updater does not install a release while a client this host
  knows is below it. See [The client check](#the-client-check).

### The client check

Weft clients decode v2 strictly: one that meets a key, value or capability it does not know refuses
the host until it is updated. So a client has to read a new value before a host serves it.

A client's build is the commit count of weft's `main` it was built from, and `min_client_build` is
the count of the weft commit the release was tested against. That is stricter than any one value
needs, and clients update themselves to it: weft's release builder publishes the head of `main` to
the Macs and, through TestFlight, to the iPhone.

At every poll, before it pauses anything or downloads the tarball, the updater holds each client in
`shuttle clients` to the minimum. One whose build is lower, `dev` or unknown holds the release. An
old client can connect for the first time after that, so the updater checks again just before it
pauses dispatch, which skips the poll with dispatch untouched, and then on every pass of the drain
and just before the install, where a hold ends the attempt at once and dispatch resumes.
`updater.log` names every client holding the release:

```
v0.8.0 is held by client "Steve’s MacBook" (5f0c9a7e-2b14-4c8d-9e31-7a6b5c4d3e2f): build 142, needs 200 or newer
skipping this poll: v0.8.0 waits until each client above has updated or been forgotten
```

To clear a hold, update the client and let it connect, or, for a device no longer in use, run
`shuttle clients forget <device>` with the id in parentheses. The next poll installs the release
with nothing else to do. A forgotten client that connects again is listed again, and holds again. An
iPhone build run from Xcode reports build `1`, so it holds every release until TestFlight's build
replaces it.

`shuttle clients --json` says, for each client and for `weft-worker`, whether it is compatible with
the host and with a release that is waiting, and the build or version each needs. The host's answer
is for the shuttle that runs the command, so ask the one installed on the host. A waiting release
is the one the updater last recorded and has not installed: held by a client, refused for its
worker, skipped for a terminal or a pause, or fallen back from. A `null` `compatible` means no
minimum is known: a dev build has none for clients, nor has a release from before
`min_client_build`, which installs without this check.

It does not cover:

- **A value weft's `main` does not read yet.** The check brings clients to that commit and no
  further. Land a new value in weft before the shuttle that serves it is tagged.
- **A client this host has never seen,** or has not seen since it was forgotten.
- **`make install`,** which bypasses the updater. Before installing by hand, hold the builds in
  `shuttle clients` to `git -C ~/code/weft rev-list --count HEAD` yourself.
- **Rolling a client back later.** Do not take a client below the running host's minimum, which is
  `host.min_client_build` in `shuttle clients --json`.
- **A weft release that failed to build.** Clients cannot reach a build that was never published, so
  it holds shuttle's releases too, and that failure is quiet today
  (weft/failed-release-builder-4af9). When every client is held at the same older build, look there.

**The first release carrying this check still needs every client checked by hand before the tag:**
the desktop on both Macs and the iPhone app, each on a build of the weft commit it is tested against
or later. The updater that installs it is the one before it, and v0.7.0 and earlier ignore
`min_client_build`.

### Checking a `weft-worker` build against a shuttle

`min_worker_version` covers a release that needs a newer worker. The other order, a worker that
ships before the shuttle that reads it, is what `shuttle worker-check` answers, before the worker
goes live:

```sh
shuttle worker-check <worker-bin> ~/code/weft/docs/service-v2
```

The answer is for the shuttle that runs it, so ask the one installed on the host that will run the
worker, not a build of this checkout. Take the fixtures from the commit the worker was built from.
weft's release builder is the intended caller. The command needs no running daemon, starts no run
and writes nothing.

Each argument after the worker is a file of events, one per line (or a `.json` holding one event),
or a directory, of which every `worker-*.ndjson` at the top level and in its `extensions` directory
is read. weft's single-event `.json` fixtures, `worker-parked.json` among them, are read only when
named. `worker-commands.ndjson` is what the host writes, not the worker, and is skipped.

| Exit | Meaning |
|---|---|
| 0 | This shuttle reads the worker and every event. |
| 3 | It does not: one line for each refusal, an event's as `<fixture>:<line>: event "<name>": <reason>`. |
| 1 | The check could not run: the worker is missing, does not start or is killed, or a fixture is missing or holds no events. A shuttle too old to have the command exits 1 too. |

Where some of it could not be checked and the rest was refused, the exit is 3.

It covers, with the daemon's own code:

- the version document: its form, and every contract and capability it names. The worker is asked for
  the extensions this shuttle takes, `install` and `handoff` (weft-service/v2 §11.8), and probed
  again without them where it exits 64, as one that predates them does;
- each fixture event's name, keys, types and envelope, and the values it is held to on its own, such
  as a stage's state or a verification's outcome.

It does not cover:

- an event change no fixture shows, which still gets through;
- the order of events;
- whether events agree with the run that was launched, the ledger or the probe, which only a live
  segment has.

### Ordering the updater does not check

**The host before `weft-worker`, for `verification`.** A worker from weft/prepare-record-one-8456
or later puts `verification` on its verify stage's `stage` event (weft-service/v2 §8.4), and a host
from before shuttle/serve-weft-run-fb12, first released in v0.7.0, refuses that event as carrying
an undeclared key, which ends the segment as a protocol failure. `min_worker_version` is only a
floor, so the updater does not catch a worker that is too new; `shuttle worker-check`, above, does.
Update the host first, by `make install` too, and do not roll it back past that release while such
a worker is installed.

**Clients and the worker, for `install` and `handoff`.** A worker from
weft/publish-verified-local-e239 or later takes the `install` step and sends a `handoff` only for a
host that names them in `--extensions` (weft-service/v2 §11.8). A host from
shuttle/serve-worker-s-beee or later names those the worker offers, and runs a worker that offers
neither as before, so either may be updated first. Two things still have an order:

- That worker refuses a landing segment of a project whose `.claude/work-hooks.json` declares a
  `postPush` until the host asks for `install` and `installs.json` has the project's entry. The
  operator writes the entries before the host is updated (weft's `docs/upgrade-runbook.md`).
- Once the worker offers them the host serves both, so every client in use must read them first.
  [The client check](#the-client-check) holds the release until each does.

**The tk server before the host, for `rework_notes`.** A host in tk's hosted mode needs its tk
server on a build with `clear_fields` on `ticket_edit` (ticket/create-groom-ticket-04c0) before it
runs shuttle/carry-reviewer-instructions-3108, first released in v0.7.0: a groom that answers a
note and assumes nothing clears the last groom's assumptions with it.

## Releases are the deploy channel

A tagged release is the deploy unit: an unreleased commit on `main` reaches a host only in a
release. `shuttle updater daemon`, the `com.shuttle.updater` job, polls the latest GitHub
Release anonymously every `SHUTTLE_UPDATER_INTERVAL_MINUTES` (5 by default, on the plist).

loom's updater is the shape, and its doc excludes apps that cannot lose in-memory state on a
restart, which is this one. A restart here kills what the daemon supervises, leaves a
forward-only ledger migrated, and reaches desktops that decode strictly. So a cycle runs:

1. **Check and download.** The manifest first, against `checksums.txt`: record the release as
   waiting, hold [every known client](#the-client-check) to it, and skip the poll for a standing
   pause or an open terminal. Then the worker against the manifest, and the tarball against
   `checksums.txt`; extract only the `shuttle` binary, refusing an archive with an entry that climbs
   out of it; stage it beside the target and run it, which must report the tag. Read the running
   build from `/v2/service`. Anything held or refused here retries at the next poll with dispatch
   untouched.
2. **Pause `weft-worker`,** with reason `update`. Clients see it on `dashboard.host`, as the
   `host` event, and on waiting entries' `host_paused`, in words that name the update. A pause
   that already stands is left alone and the poll skipped: the updater never takes over or lifts
   an operator's, auth or streak pause.
3. **Drain.** Wait for the ledger to show nothing a restart would kill, never signalling anything.
   A client the release would lock out that connects meanwhile ends the attempt. Then raise the
   [restart barrier](#the-restart-barrier), which makes that final check and holds it true: from
   here only a client that first connects before the install stops the update.
4. **Back up** `runs.db` with `VACUUM INTO`, which reads through the WAL, to
   `~/.shuttle/backups/runs.db.<stamp>.pre-<tag>`. The newest three are kept.
5. **Install.** Check the clients once more, then rename the staged binary over
   `~/.local/bin/shuttle`, keeping the old one as `shuttle.previous`. A rename, never a write in
   place: macOS kills a process whose signed executable's pages change.
6. **Restart** the daemon and watchdog: `<new binary> updater rebootstrap`, which is bootout and
   bootstrap. It re-registers the export job first, following config.json as `install daemon`
   does (installed when `export.destination` is set, removed when not): launchd spawns that job
   afresh every day and would refuse the new binary under the old registration. `launchctl kickstart` leaves a running job alone, and `-k` has launchd refuse a
   binary signed differently from the one it bootstrapped; see loom's "macOS caveat".
7. **Confirm** `/v2/service` reports `shuttle <tag>`, exactly.
8. **Resume,** lifting the pause and the barrier together, then restart the updater itself, last,
   through a detached helper.

### What counts as drained

Every row of `runs` still claimed or running, of any agent and any segment kind: scheduled agents
such as `daily`, manual `shuttle run`s, hosted segments, reconcile, cleanup and archive workers.
The restart pass reaps them all, and neither a cron slot nor a manual run stops for a pause on
`weft-worker`. A run whose email is still going out counts too, for ten minutes after it ends:
its row completes before the send.

So does every open terminal: `starting`, `live` or `detached`, repair sessions and others alike.
§9.4 says sessions do not survive a daemon restart, and one left detached is as live as an
attached one. A terminal ends only when someone ends it, so an open one does not start a drain:
**the update waits, polling, with dispatch open, until the terminal is closed**, and one opened
during a drain ends that attempt at once. A forgotten terminal holds updates back indefinitely,
and `updater.log` names it at every poll.

The bound is two hours. Past it the updater lifts the pause, leaves the old binary running, and
stays away for six hours: dispatch is worth more than a prompt update, and what ran out the bound
may be a row that never closes.

### The restart barrier

Neither a cron slot, a manual run nor a terminal waits on `weft-worker`'s pause, and an operator
can lift the pause, so a drain that reads clear proves nothing about the moment of the restart. The
barrier closes that gap. One ledger transaction checks that the update pause stands and nothing a
restart would kill remains, and writes the `restart_barrier_until` row of `weft_settings`. Every
ledger transaction opens with `BEGIN IMMEDIATE`, which takes SQLite's write lock across processes,
so a claim either committed first, and the check sees its row and ends the attempt, or runs after
and is refused.

Until the update ends, fall-back included:

- **A scheduled slot** writes no row and logs `action=hold reason=restarting` to `daemon.log`. The
  cursor stays behind it, so the first tick after the update claims that same slot.
- **`shuttle run`** exits with an error naming the update and records nothing.
- **A new terminal** is refused 409 `repository_reserved`, with a message naming the update. Clients
  decode error codes strictly, and that is the code `POST /v2/terminals` already answers for work
  that holds a session off, whatever the target.
- **Hosted dispatch** stays shut on the update pause, which the barrier pins. Waiting entries keep
  their place as `host_paused`. What a settlement claims instead of dispatch, a reconcile for a lost
  landing or the new run of an archived one, is claimed as a segment closes, and with nothing in
  flight nothing closes.

`shuttle resume weft-worker` under the barrier cannot lift the pause, since that pause is what keeps
dispatch shut. It prints `weft-worker stays paused while an update restarts shuttle, and resumes when
the update ends`, clears the failure streak at once, and leaves the pause as the update's, so
dispatch opens when the update ends, however it ends. `shuttle pause` under the barrier does not
abandon the update either, and its pause stands afterwards. A resume after that pause hands it back
to the update.

The barrier writes nothing a client reads: `dashboard.host` and the `host` event follow the pause as
they did. The one event it causes is the change of words when a resume hands an operator's pause
back to the update.

The fall-back's restart is covered. A new build that came up but was never confirmed can otherwise
claim work, and that restart would kill it, so the barrier stays up until the fall-back ends. It
goes up before the backup, so a restored ledger brings it back too.

It cannot wedge the host. Every way out of a cycle takes it down with the pause, in one transaction,
whichever pause stands, and the first poll after a crash does the same. An updater that never comes
back leaves it to lapse by itself after 30 minutes, when held work starts again and `shuttle resume
weft-worker` lifts the pause as usual.

Two windows are left:

- **The lapse.** The bounded steps reach the last restart under five minutes after the backup, so
  only a backup that hangs or an updater suspended past 30 minutes reaches it: work admitted after
  the lapse is killed by the restart that follows.
- **A daemon in its own restart pass.** If the daemon crashes during a drain, launchd restarts it,
  and its restart pass closes the rows the drain was waiting on, then claims what follows them in a
  later transaction: a reconcile for a lost landing, the new run of an archived one. A barrier that
  rises between the two sees an empty host, the claim does not read it, and the update's restart
  interrupts that one segment. The next restart pass accounts for it like any other.

### When it fails

Every failure lifts the pause and the barrier, and writes the reason to `~/.shuttle/updater.log`, which records
each step, decision and refusal. Dispatch picks up within one catalog poll (5s): `watchCatalog`
dispatches on every pass, which is how a pause lifted from another process reaches the queue,
with or without a daemon restart.

- **Before the install,** nothing has changed.
- **From the install on,** a restart or confirmation that fails renames `shuttle.previous` back,
  bootstraps it, and confirms the old build returned. If the new build moved the ledger's schema,
  the old binary would refuse it, so the jobs are stopped and the backup restored first. What the
  ledger took in since the backup is lost from the live record and kept beside the backups as
  `runs.db.<stamp>.failed-<tag>`.
- **A release that fell back** is not tried again until a newer one ships or the updater restarts.
- **A fall-back that fails** still lifts the pause and logs `the host needs an operator`, with one
  exception. If the ledger restore fails after a migration, this binary cannot open the ledger
  that remains, so neither the fall-back nor any later poll can reach the pause. The daemon is
  stopped at that point, `updater.log` says the ledger must be repaired, and the pause stands until
  an operator repairs it or installs a newer binary; the next poll then lifts it.
- **A crash** cannot leave dispatch paused: every poll, the first one after a restart included,
  starts by lifting an update pause no running cycle holds, and the barrier with it.

`shuttle resume weft-worker` during a drain abandons the update at the next check, as does `shuttle
pause`, whose pause then stands. Once the barrier is up neither does: see
[The restart barrier](#the-restart-barrier).

If the updater stops polling after an update (no new lines in `updater.log`), its detached helper
died between bootout and bootstrap. `shuttle install updater` brings it back.

If the updater's own restart fails before the bootout (the helper never starts, fails to write or
lint its plist, or dies in its sleep), the old build keeps polling. It knows the release is
installed, so it logs `up to date` rather than repeating the update. If that release migrated the
ledger, though, the old build cannot open it and fails at `open ledger` on every poll. `shuttle
install updater` is the remedy in both cases.

### Dev builds

As in loom, a `dev` build always updates to the latest release, whatever that is, so a host never
stays on an unreleased binary. `make install` on a host running the updater therefore lasts until
the next poll, or as long as something holds that release; to run an unreleased build for longer,
`launchctl bootout` the updater first.

**From source, use a scratch state root.** A command run from a checkout opens `~/.shuttle`, the
host's own state, unless `SHUTTLE_HOME` says otherwise:

```sh
SHUTTLE_HOME=$(mktemp -d) go run ./cmd/shuttle clients --json
```

The scratch root starts empty, with a fresh ledger and no `config.json`. It does not cover launchd:
`install daemon`, `install updater` and `uninstall` act on the host's real jobs whatever
`SHUTTLE_HOME` says, and an install pins the scratch root into them. Do not run those from a
checkout.

A dev build refuses to migrate `~/.shuttle/runs.db`, and leaves its schema as it was:

```
refusing to migrate the live run ledger from a dev build: /Users/you/.shuttle/runs.db is at schema 17 and this build would move it to 18, ...
```

The checkout's schema is newer than the host's ledger. Migrations only go forward, so one command
would leave the installed shuttle unable to open its own ledger. The refusal covers only that: where
the schemas match, a dev build opens the live ledger, and a command that writes, writes to it.

**`make install` is the deliberate step.** It stamps `version.LiveLedgerMigration`, which `make dev`,
`go build` and `go run` leave unset, so the build it installs migrates the ledger the first time it
opens it. After that an older release cannot open the ledger, so back up `runs.db` first, and leave
the updater out until a release with that schema ships: one that polls sooner installs the latest
release, which cannot start, and falls back. `shuttle install daemon` starts the updater too, so
boot the jobs out and start the daemon and watchdog alone, as in steps 1 and 4 of
[the recovery](#recovering-a-ledger-a-newer-build-has-migrated).

### A host's first update

A host without the updater needs it installed once by hand, at a point you would otherwise have
installed by hand: pause `weft-worker`, wait until nothing runs, back up `runs.db`, `make install`,
`shuttle install daemon`, check `host_build`, resume. That build is `dev`, so its updater installs
the latest release at its first poll that nothing holds. It also migrates an older ledger as it
starts, so install from a commit whose schema the latest release has. The repository must be public
by then: the updater fetches with no credential, and until there is a public release it logs a 404 at
every poll and does nothing else.

`weft.listen` must be set, to an address the daemon itself accepts: `127.0.0.0/8` or
`100.64.0.0/10`. With no `/v2/service` to confirm a build against, the updater refuses every release,
and it reads the service token only after that check, since the token travels over plain HTTP.

## Recovering a ledger a newer build has migrated

Every ledger command of the installed shuttle fails, and `updater.log` repeats the same error after
`open ledger`:

```
run ledger schema is newer than this binary: on disk 18, this binary writes 17
```

A daemon that opened the ledger before the migration keeps running, and fails at its next restart.
The updater cannot repair this: it opens the ledger before it looks for a release, so a newer release
does not reach the host by itself.

**1. Stop the jobs.** This ends whatever the daemon is running, open terminals included. If it is
still up, let its runs finish first; this lists them:

```sh
sqlite3 ~/.shuttle/runs.db "SELECT id, agent, status FROM runs WHERE status IN ('claimed','running')"
```

Then, the updater first and the watchdog before the daemon it revives:

```sh
launchctl bootout gui/$(id -u)/com.shuttle.updater
launchctl bootout gui/$(id -u)/com.shuttle.export
launchctl bootout gui/$(id -u)/com.shuttle.daemon-watchdog
launchctl bootout gui/$(id -u)/com.shuttle.daemon
```

A job that is not installed, as `com.shuttle.export` may not be, prints an error and changes nothing.

**2. Back up the ledger as it is.** `VACUUM INTO` reads through the WAL, which a plain copy of
`runs.db` misses:

```sh
mkdir -p ~/.shuttle/backups
sqlite3 ~/.shuttle/runs.db "VACUUM INTO '$HOME/.shuttle/backups/runs.db.migrated'"
```

It refuses a file that already exists. The updater never prunes one of this name.

**3. Take the first of these that applies.**

- **Install a build that reads the schema.** Nothing is lost. A tag's schema is in its source:

  ```sh
  git show v0.8.0:internal/ledger/schema.go | grep 'const schemaVersion'
  ```

  Where the latest release's is at least the ledger's, check out that tag, run `make install`, and go
  to step 4: the updater then replaces that dev build with the release. Where no release's is, run
  `make install` from the commit that migrated the ledger and start only the daemon and watchdog, as
  step 4 says. `make install` skips [the client check](#the-client-check).

- **Reverse the migration by hand,** only where every migration since the installed release did
  nothing but create tables, and those tables are empty. `git diff v0.7.0 -- internal/ledger/`, with
  the installed release's tag, shows what they did. One that drops, rewrites or adds to an existing
  table is not reversed this way. Schema 18 only created `weft_clients`, so on 2026-12-28, with this
  printing 0:

  ```sh
  sqlite3 ~/.shuttle/runs.db "SELECT count(*) FROM weft_clients"
  ```

  the way back to 17 was:

  ```sh
  sqlite3 -bail ~/.shuttle/runs.db "BEGIN IMMEDIATE; DROP TABLE weft_clients; UPDATE schema_meta SET value='17' WHERE key='schema_version'; COMMIT;"
  ```

- **Restore a backup from before the migration.** Everything the ledger recorded since the backup is
  lost: runs and their costs, queue entries, answers, pauses. The updater's are
  `~/.shuttle/backups/runs.db.<stamp>.pre-<tag>`, taken only when it installs a release, so the newest
  is as old as the last update. Where `export.destination` is set, `runs.db` there is a daily copy and
  may be newer; the next export replaces it. Check that the installed release reads the one you pick,
  which it does at its own schema or an older one:

  ```sh
  sqlite3 <backup> "SELECT value FROM schema_meta WHERE key='schema_version'"
  ```

  Then remove the old sidecars with the ledger they belong to, since SQLite can apply a leftover
  `-wal` to the restored file:

  ```sh
  rm -f ~/.shuttle/runs.db-wal ~/.shuttle/runs.db-shm
  cp <backup> ~/.shuttle/runs.db
  ```

  An updater's backup was taken with dispatch paused for that update. The updater's first poll lifts
  the pause.

**4. Start the jobs.** With `SHUTTLE_HOME` unset, `~/.local/bin/shuttle install daemon` starts all of
them. For a build no release matches yet, start these two alone, and boot the updater out again if a
login brings it back:

```sh
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.shuttle.daemon.plist
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.shuttle.daemon-watchdog.plist
```

`shuttle status` then reads the ledger and shows the daemon running.
