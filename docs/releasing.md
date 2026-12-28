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
secret, a read-only credential on `EnderRealm/weft` and `EnderRealm/warp`. Then it runs
`goreleaser release --clean`, which:

1. Builds `shuttle` for darwin/arm64 with `CGO_ENABLED=1`. The tag drives `shuttle
   version`, and `host_build` on `/v2/service`, through `-X
   shuttle/internal/version.Current={{ .Tag }}`.
2. Checks the built binary with `scripts/verify-release-binary.sh`, before anything is
   archived.
3. Builds `shuttle_<version>_darwin_arm64.tar.gz`, and a `checksums.txt` covering it and
   `release/manifest.json`.
4. Publishes a GitHub Release with those assets and a GitHub-native changelog.

The workflow can also be dispatched by hand (`gh workflow run release.yml --ref main`). A
dispatched run on a branch checks out and runs the tests, and skips GoReleaser, which runs only
on a `v*` tag: it is how to check the suite on the release runner without publishing.

Config lives in [`.goreleaser.yml`](../.goreleaser.yml). Validate a change locally before
pushing a tag:

```sh
goreleaser check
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

`release/manifest.json` is what a release says it needs of the host. Set it in the commit you
tag.

- **`min_worker_version`** is the oldest `weft-worker` the release runs against. The updater
  reads it before it pauses anything, holds it to what `weft.worker_bin` probes as (the
  version in `worker_version`, `weft-worker 0.2.0 (weft@dev)`), and refuses a release asking
  for a newer worker, at every poll, until the worker is updated. A worker it cannot probe is
  refused the same way.
- **The desktop has no such check yet.** Weft clients do not report their versions, so the
  oldest desktop a release supports is a rule held here, by whoever tags: **never serve a v2
  value the current desktop release does not decode.** The desktop decodes v2 strictly, so a
  host serving a value the installed desktop does not know puts every connected desktop in its
  refused state. A new value ships in a desktop release first, and only then in a host release
  (weft/decode-acceptance-criteria-1c0c was that ordering fix).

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
or a directory, of which every `worker-*.ndjson` at the top level is read. weft's single-event
`.json` fixtures, `worker-parked.json` among them, are read only when named. `worker-commands.ndjson`
is what the host writes, not the worker, and is skipped.

| Exit | Meaning |
|---|---|
| 0 | This shuttle reads the worker and every event. |
| 3 | It does not: one line for each refusal, an event's as `<fixture>:<line>: event "<name>": <reason>`. |
| 1 | The check could not run: the worker is missing, does not start or is killed, or a fixture is missing or holds no events. A shuttle too old to have the command exits 1 too. |

Where some of it could not be checked and the rest was refused, the exit is 3.

It covers, with the daemon's own code:

- the version document: its form, and every contract and capability it names;
- each fixture event's name, keys, types and envelope, and the values it is held to on its own, such
  as a stage's state or a verification's outcome.

It does not cover:

- an event change no fixture shows, which still gets through;
- the order of events;
- whether events agree with the run that was launched, the ledger or the probe, which only a live
  segment has.

### Precondition for the first release that writes the `host` event

The `host` event (weft-service/v2 §10) is the first such value. Strict decoders refuse an event
name they do not know, which ends a client's connection on the refused state, and this host
writes one the first time dispatch pauses or resumes, which an update always does.

**Do not tag the first release carrying it until every client in use reads it:** the desktop on
both Macs and the iPhone app. A build that reads it works against a host with or without it, so
that step can finish well ahead of the tag. weft's `docs/upgrade-runbook.md`, "Writing the `host`
event", is the rollout, and the same order holds for a `make install` of this code. Do not roll a
client back past that build afterwards.

### Precondition for the first release that declares `ticket_test`

The `ticket_test` capability and `last_test` (weft-service/v2 §5.5) are the next such values, with
the `testing` status and `counts.testing` beside them. §5.5's rollout has a host serve the status
and the count no later than it declares `ticket_test`.

**Do not tag the first release carrying `ticket_test` until both hold:**

- shuttle/bump-tk-treat-9efb is in it.
- Every client in use, the desktop on both Macs and the iPhone app, runs a build that reads
  `last_test` and the capability (weft/weft-client-decodes-ee81).

The same order holds for a `make install` of this code. Do not roll a client back past that build
afterwards.

### Precondition for the first release that serves `attachments` or declares `image_reader`

A ticket's `attachments` and the `image_reader` capability (weft-service/v2 §5.6) are the next such
values. This host serves the key on every ticket and declares the capability whether or not a token
is configured, so either is in the first release of this code. Older clients refuse the key and the
id, and the builds of the section above, from weft/weft-client-decodes-ee81, are among them.

**Do not tag the first release carrying either until every client in use reads both:** the desktop
on both Macs and the iPhone app, each on a build from weft/contract-add-ticket-90c9 or later. Such a
build works against a host with or without either, so that step can finish well ahead of the tag.
weft's `docs/upgrade-runbook.md`, "Serving `attachments` and `image_reader` (§5.6)", is the rollout,
and the same order holds for a `make install` of this code. Do not roll a client back past that
build afterwards.

### Precondition for the first release that serves `workflow_kind` or the `generic` reason

A ticket's `workflow_kind`, `how`, `commands`, `machine` and `observer`, and the `generic`
eligibility reason (weft-service/v2 §5.9), are the next such values. This host serves the five keys
on every ticket summary and gives the reason on every generic ticket, so all of them are in the
first release of this code. Older clients refuse the keys and the reason, and the builds of the
sections above are among them.

The rest of what this host serves of §5.9 needs the same client build: a report's `book`, the `book`
event, and the `book_not_found`, `not_generic` and `not_reopened` codes. This host does not declare the
`books` capability, which such a build reads as not served, so its absence needs no precondition.
Declaring it is shuttle/declare-books-capability-d1fd, under the same client build.

**Do not tag the first release carrying them until every client in use reads them:** the desktop
on both Macs and the iPhone app, each on a build from weft/contract-books-steps-b3bf or later. Such
a build works against a host with or without them, so that step can finish well ahead of the tag.
weft's `docs/upgrade-runbook.md`, "Serving books (§5.9)", is the rollout, and the same order holds
for a `make install` of this code. Do not roll a client back past that build afterwards.

### Precondition for the first release that serves `report` or declares `report_moves` or `report_token`

A ticket's `report`, the `report_moves` and `report_token` capabilities and the `not_a_report`,
`move_not_admitted` and `no_move_to_undo` codes (weft-service/v2 §5.8) are the next such values.
This host serves the key on every ticket summary and declares both ids, `report_token` whether or
not an intake is configured, so all of them are in the first release of this code. Older clients
refuse the key, the ids and the codes.

**Do not tag the first release carrying them until every client in use reads them:** the desktop
on both Macs and the iPhone app, each on a build from weft/contract-reports-ticket-c4e1 or later.
Such a build works against a host with or without them, so that step can finish well ahead of the
tag. weft's `docs/upgrade-runbook.md`, "Serving `report`, `report_moves` and `report_token` (§5.8)",
is the rollout, and the same order holds for a `make install` of this code. Do not roll a client
back past that build afterwards.

### Precondition for a release that declares `notebook`

The `notebook` capability, its `observer_not_found`, `notebook_entry_not_found` and
`notebook_entry_retired` codes and the `notebook` event (weft-service/v2 §5.7) are such values too.
This host declares the capability on every build, `not_served` where no observer registration holds a
notebook, so holding none does not lift the condition. Older clients refuse the id, the codes and the
event.

**v0.5.0 was the first release carrying them (shuttle/serve-observer-s-2cd4), so the condition holds
now for every client that connects:** the desktop on both Macs and the iPhone app, each on a build from
weft/contract-observer-s-a050 or later. Update a client from before it before connecting it, and do
not roll one back past that build. weft's `docs/upgrade-runbook.md`, "Serving `notebook` (§5.7)", is
the rollout.

### Precondition for a release that declares `project_bind`

The `project_bind` capability and its `project_not_unbound`, `no_origin`, `restart_blocked` and
`bind_failed` codes (weft-service/v2 §5.10) are such values too. This host always declares the
capability, and serves it. Older clients refuse the id and the codes.

**v0.5.0 was the first release carrying them (shuttle/serve-bind-action-1abf), so the condition holds
now for every client that connects:** the desktop on both Macs and the iPhone app, each on a build from
weft/contract-add-bind-c832 or later. Update a client from before it before connecting it, and do not
roll one back past that build. weft's runbook has no section for it; the rollout is in the contract's
§5.10.

### Precondition for the first release that serves `verification`

`verification` on a run's `verify` stage row and on its `stage` event (weft-service/v2 §8.4) is the
next such value, from shuttle/serve-weft-run-fb12. This host serves the key only where the worker
reported it, so it reaches clients once `weft-worker` is a build from weft/prepare-record-one-8456 or
later. Clients from before that ticket refuse the key.

Such a worker needs this host too: an older host refuses the worker's `stage` event as carrying an
undeclared key, and the segment ends as a protocol failure. `min_worker_version` is only a floor, so
nothing checks this. **Update in this order:**

1. Every client in use, the desktop on both Macs and the iPhone app, to a build from
   weft/prepare-record-one-8456 or later. Such a build works against a host with or without the key,
   so this step can finish well ahead of the tag.
2. The host, to the first release carrying shuttle/serve-weft-run-fb12.
3. `weft-worker`, to a build from weft/prepare-record-one-8456 or later.

The same order holds for a `make install` of this code. Do not roll a client back past that build
afterwards, or the host back past step 2 while such a worker is installed.

### Precondition for the first release that declares `rework_notes`

The `rework_notes` capability (weft-service/v2 §5.8) is the next such value, from
shuttle/carry-reviewer-instructions-3108. This host declares it on every build, `not_served` where no
report-triggered agent is loaded, so a host without the groomer does not lift the condition. Clients
from before weft/contract-reviewer-s-b0f1 refuse a discovery document carrying the id, and so the host.

**Do not tag that release until every client in use, the desktop on both Macs and the iPhone app,
runs a build from weft/contract-reviewer-s-b0f1 or later.** Such a build works against a host with or
without the id, so the clients can be updated well ahead of the tag. The same holds for a
`make install` of this code. Do not roll a client back past that build afterwards. weft's
`docs/upgrade-runbook.md`, "Serving `rework_notes` (§5.8)", is the rollout.

A host in tk's hosted mode also needs its tk server on a build with `clear_fields` on `ticket_edit`
(ticket/create-groom-ticket-04c0): a groom that answers a note and assumes nothing clears the last
groom's assumptions with it.

### Precondition for the first release that declares `ticket_correct`

The `ticket_correct` capability (weft-service/v2 §5.11) is the next such value, from
shuttle/apply-corrected-grooming-8ba7. This host declares it on every build, and serves it. Clients
from before weft/contract-correct-ticket-f195 refuse a discovery document carrying the id, and so the
host. That includes the builds of the sections above.

**Do not tag that release until every client in use, the desktop on both Macs and the iPhone app,
runs a build from weft/contract-correct-ticket-f195 or later.** Such a build works against a host with
or without the id, so the clients can be updated well ahead of the tag. The same holds for a
`make install` of this code. Do not roll a client back past that build afterwards. weft's
`docs/upgrade-runbook.md`, "Serving `ticket_correct` (§5.11)", is the rollout.

## Releases are the deploy channel

A tagged release is the deploy unit: an unreleased commit on `main` reaches a host only in a
release. `shuttle updater daemon`, the `com.shuttle.updater` job, polls the latest GitHub
Release anonymously every `SHUTTLE_UPDATER_INTERVAL_MINUTES` (5 by default, on the plist).

loom's updater is the shape, and its doc excludes apps that cannot lose in-memory state on a
restart, which is this one. A restart here kills what the daemon supervises, leaves a
forward-only ledger migrated, and reaches desktops that decode strictly. So a cycle runs:

1. **Download and verify.** The tarball and manifest against `checksums.txt`, the worker against
   the manifest; extract only the `shuttle` binary, refusing an archive with an entry that climbs
   out of it; stage it beside the target and run it, which must report the tag. Read the running
   build from `/v2/service`. Anything refused here retries at the next poll with dispatch
   untouched.
2. **Pause `weft-worker`,** with reason `update`. Clients see it on `dashboard.host`, as the
   `host` event, and on waiting entries' `host_paused`, in words that name the update. A pause
   that already stands is left alone and the poll skipped: the updater never takes over or lifts
   an operator's, auth or streak pause.
3. **Drain.** Wait for the ledger to show nothing a restart would kill, never signalling anything.
   Then raise the [restart barrier](#the-restart-barrier), which makes that final check and holds
   it true: from here the update runs to its end.
4. **Back up** `runs.db` with `VACUUM INTO`, which reads through the WAL, to
   `~/.shuttle/backups/runs.db.<stamp>.pre-<tag>`. The newest three are kept.
5. **Install.** Rename the staged binary over `~/.local/bin/shuttle`, keeping the old one as
   `shuttle.previous`. A rename, never a write in place: macOS kills a process whose signed
   executable's pages change.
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
the next poll; to run an unreleased build for longer, `launchctl bootout` the updater first.

### A host's first update

A host without the updater needs it installed once by hand, at a point you would otherwise have
installed by hand: pause `weft-worker`, wait until nothing runs, back up `runs.db`, `make install`,
`shuttle install daemon`, check `host_build`, resume. That build is `dev`, so its updater installs
the latest release at its first poll. The repository must be public by then: the updater fetches
with no credential, and until there is a public release it logs a 404 at every poll and does
nothing else.

`weft.listen` must be set, to an address the daemon itself accepts: `127.0.0.0/8` or
`100.64.0.0/10`. With no `/v2/service` to confirm a build against, the updater refuses every release,
and it reads the service token only after that check, since the token travels over plain HTTP.
