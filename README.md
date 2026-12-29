# shuttle

A Go harness being built for scheduled, sandboxed, budgeted agent runs. Its first
target is a daily report across the coding-agent estate, assembled from loom, tk,
git history, and prior reports, then delivered by email.

## Current implementation

Agent validation, cron slot scheduling, the SQLite ledger, inspection commands,
restart reaping, prompt dry runs, and the live execution pipeline are implemented.
Manual and daemon claims use the same preflight, provider, sandboxed Claude,
classification, output-validation, and application path; every attempt retains
its inputs, prompt, transcript, result, and applied-output record.

When `config.json` contains a `weft` block, the installed daemon also hosts the
private weft service on the configured loopback or Tailscale address. It speaks
`weft-service/v2` (weft's `docs/service-v2-contract.md`) as a developmental
host: discovery, the full catalog of every registered project and ticket with
eligibility, the dashboard, run history, questions and the state stream, with
not-served capabilities answering 501. The catalog reads tk through
`pkg/ticket`, refuses a partial tk read rather than serving it, and rereads the
store every five seconds so edits made outside Shuttle reach clients as catalog
events. Where tk's config names a `server`, the catalog and admission read that
tk server instead and follow its event stream, a server that cannot be reached
is refused as a partial read is, and ticket edits, marks, tests, reopen decisions,
reports, grooms and observer ticket actions are written there. That needs
Shuttle's client marked `delegate: true` in the server's clients file
(`docs/phase1-design.md` §8.4). Launches, frontier selections, answers and
resumes enter one durable admission queue under a host-wide cap (default 3, `PUT /v2/queue/capacity`);
dispatch takes the repository reservation and a slot, mints the run, and
spawns a `weft-remote/v1` worker segment through the supervisor. Waiting work
survives clients closing and a daemon restart; `shuttle pause weft-worker`
pauses dispatch without refusing admission. The daemon log names the host,
the SHA-256 of each idempotency key, and every entry and run a request or
dispatch touched. `weft-remote/v1` routes keep serving reads; every v1
mutation answers 503 `host_paused`, though a recorded v1 idempotency key still
replays.
Opening an existing `runs.db` migrates it in place (§14.1 of that contract):
back it up first, as `runs.db.v1-<stamp>`. A build from a checkout refuses to
migrate `~/.shuttle/runs.db`, unless `make install` built it.

A completed run whose output is not silent and whose manifest declares an
`email` output emails its report through Cloudflare Email Service, using
`config.json`'s `email` block and a Keychain token read at each send:
`report.md` as the text part, its rendering as HTML, and `X-Shuttle-Run` and
`X-Shuttle-Agent` headers. A 429 or 5xx is retried once after 30 seconds; any
other refusal, or a recipient neither delivered nor queued, records the run's
delivery `failed` with the error, and a 401 or 403 also opens an incident. A
report is `pending` only while its send is in flight; one a daemon restart
interrupts stays pending, and nothing resends a pending or failed report.
`--no-deliver` records `skipped`, as a silent run or one with no email output
does, keeps the retained output and any filed report, and drops the sender's
configuration from preflight.
`install daemon` installs the KeepAlive launchd job, a
companion watchdog that recovers macOS 26's deferred respawns, and the updater
that installs new releases; `uninstall` removes all three while preserving
state. `preflight [agent]` checks declared local
requirements without a model call, and `resume <agent>` clears a pause and its
failure counter. `pause` prevents new claims until that resume. `deliver --test`
sends one test email through the configured sender and writes no ledger row;
`prune` appears in the design/help text but is not implemented.

## Build and check

Requires Go 1.26. macOS is the target for Keychain, process-identity checks, and
the planned launchd integration. Git is needed to initialize reports and collect
repository history.

```sh
make dev
./shuttle version
./shuttle run --help
go test ./...
go vet ./...
```

`make dev` builds `./shuttle`. `make install` builds the binary into
`~/.local/bin`; run `shuttle install daemon` separately to install the service.
Once the updater runs, that binary is a dev build and the next poll replaces it
with the latest release, unless something holds that release. On a host that runs
Shuttle, set `SHUTTLE_HOME` to a scratch directory for commands run from a
checkout ([docs/releasing.md](docs/releasing.md#dev-builds)).
The daemon environment is persisted to `~/.shuttle/daemon-env` and contains
only `SHUTTLE_HOME`, `SHUTTLE_AGENTS_DIR`, and the baked `PATH`; credentials
remain in Keychain. Default tests exercise local fixtures, temporary stores, and
stub processes. `SHUTTLE_LIVE_CLAUDE=1` enables a paid model test and
`SHUTTLE_LIVE_SRT=1` enables real sandbox tests; leave both unset for ordinary
checks.

## Configure and preview a daily run

From the repository root, select this checkout's agent definitions and initialize
the state directory:

```sh
export SHUTTLE_AGENTS_DIR="$PWD/agents"
./shuttle agents
./shuttle install
```

State defaults to `~/.shuttle`; set `SHUTTLE_HOME` to use another directory.
`install` creates that directory and a local `reports/` git repository with no
remote. It does not write `config.json` or configure credentials.

Create `config.json` in the state directory before a dry run. This minimal example
supplies the daily providers' paths; replace each absolute path with your own:

```json
{
  "paths": {
    "loom_home": "/Users/you/.loom",
    "loom_bin": "/Users/you/.local/bin/loom",
    "tk_config": "/Users/you/.ticket/config.yaml"
  }
}
```

The daily inputs need the existing loom data and a loom executable supporting
`work-report`, plus the tk configuration/store and its registered repositories.
The full configuration shape, including credential **Keychain item names**, is in
[the phase-one design](docs/phase1-design.md). Unknown config keys are rejected.
Agent lookup uses `SHUTTLE_AGENTS_DIR`, then `config.json`'s `agents_dir`, then
`~/code/shuttle/agents`.

Hosted weft runs add this block; the bearer token, the Claude OAuth token
and Folio's image-reader token are Keychain generic passwords and never appear in the
file or launchd plist:

```json
{
  "weft": {
    "listen": "100.101.102.103:7431",
    "keychain_item": "weft-remote-token",
    "oauth_keychain_item": "weft-claude-oauth-token",
    "worker_bin": "/Users/you/.local/bin/weft-worker",
    "weft_root": "/Users/you/.shuttle/weft",
    "segment_timeout_seconds": 21600,
    "repositories": {"shuttle": "/Users/Shared/weft/repos/shuttle"},
    "agent_users": ["weftagent1", "weftagent2", "weftagent3"],
    "image_reader": {"origin": "https://folio.example.com", "keychain_item": "folio-image-reader-token"},
    "folio": {"origin": "https://folio.example.com", "keychain_item": "folio-agent-token"},
    "report_intake": {"keychain_item": "snag-report-token"}
  }
}
```

`agent_users` are the hosted slots' macOS users, provisioned by
`scripts/agent-users/setup.sh` (`docs/agent-users.md`). Each live segment runs
as one of them, never shared: its worker is launched with `--agent-user <user>
--worktree-root /Users/Shared/weft/worktrees`, and every new run's worktree is
under that root. A user returns to the pool only once its segment has settled,
which waits until `sudo -n -u <user> pkill -KILL -U <user>` has left no process
of the user but the services launchd respawns in its session; a stop, a timeout
and a daemon restart wait the same way. A duplicate, a name that is not an
account name, the operator, a member of `admin` or `staff`, or an account whose
groups cannot be read refuses the load, naming the entry, as does a second name
with an earlier entry's uid. So does a `weft_root` at or inside
`/Users/Shared/weft/worktrees` or `/Users/Shared/weft/repos`, which agent users
can write. The
capacity is the ledger's, set with `PUT /v2/queue/capacity`: unset, it is three
or the number of agent users, whichever is fewer; the route refuses one above
that number, and a stored one above it stops the service from starting.

The `sandbox` block this key replaced is an unknown key now, which refuses the
load: when deploying a shuttle that runs segments as agent users, remove
`weft.sandbox` from `config.json` and add `weft.agent_users`. A run whose
worktree is under `weft_root`, launched before, is not answered or resumed: its
answer or resume fails its preflight, and only its cleanup, archive and
reconcile still run.

`oauth_keychain_item` (default `weft-claude-oauth-token`) names a login-Keychain
generic password holding a long-lived token from `claude setup-token`; the daemon
reads it at each launch and hands it to the worker as `CLAUDE_CODE_OAUTH_TOKEN`,
which reaches the agent user through the sudoers `env_keep`, because an agent
user cannot read the Keychain where the CLI keeps the subscription credential.
A shuttle agent whose manifest sets `runtime.auth` to `subscription` (all of `agents/`)
runs on the same item (phase 1 design §7.4). It is never in argv. The daemon refuses a listener outside loopback or
`100.64.0.0/10`, and refuses each segment before spawning the worker if that item
is missing or the worker does not list the `agent_user` capability.

`image_reader` (optional) is where a ticket's pictures are (weft-service/v2 §5.6):
Folio's `origin`, `https://host` or `https://host:port` and nothing after it, and the
login-Keychain generic password holding Folio's `IMAGE_READER_TOKEN`. Set both or
neither: one alone, or any other origin, refuses the load. Put the token there with

```sh
security add-generic-password -U -a "$USER" -s folio-image-reader-token -w
```

which prompts for the value, so it is in neither the shell history nor argv, and leaves
the item readable by `security` without a prompt, which is how the daemon reads it. A
client with the bearer token gets the origin and the token from `GET /v2/image-reader`,
the only response that carries the token. The daemon reads the item at each request, so
a rotation is the same command again with no restart; adding the block takes one. Unset,
`image_reader` is declared not served, and so is an item that is missing, does not answer
within two seconds, or is not visible ASCII, with a reason that names the item. Tickets
carry their `attachments` either way.

`folio` (optional) is where each book's `book/v1` document is read (weft-service/v2
§5.9): Folio's `origin`, held to the same shape as `image_reader`'s, and the
login-Keychain generic password holding Folio's agent token, put there as above. Set
both or neither. A book is an epic carrying `book_artifact` and `book_revision`; the
daemon reads that revision's document once, on its watch of tk, and keeps it, since a
Folio revision never changes. Unset, no document is read and every book is served with
its tickets not yet placed. A book served with no document — the block unset, the
document missing, refused or not `book/v1` — is named once in the host log with why.
Each time a book with its document changes revision, the daemon pushes it, as
`GET /v2/books/{project}/{slug}` serves it, to its artifact's live state in Folio with the
same token, outside every lock; a push Folio cannot take is retried every 15 seconds, one
it refuses waits for the book's next change, and each is named in the host log.
On the same watch the daemon reads every notebook a `held_notebook` observer
registration names, and joins each book with the entries whose ticket is one of its
steps or its epic: the Observed groups, each exit criterion's question (asked of the
epic in the criterion's exact words), and the observer's latest reading of the epic's
other questions as Where we are. A notebook that cannot be read is named once in the
host log, and the books are served without it.

`report_intake` (optional) names the login-Keychain generic password holding the
report-only token snag's intake takes (snag's `docs/report-contract.md`), put there as
above. `POST /snag/v1/reports` accepts that token and no other, the bearer token
included, and every other route refuses it. The daemon reads the item at each report,
and an item that holds the bearer token's value refuses every report. Unset, the
intake refuses every report. A report is stored in the ledger and answered before
anything else; then, outside every lock, its picture is uploaded to `folio` and one bug
is filed in `backlog` in the project it names, with the picture as its `before` and
the extra fields `report` (the report's id) and `report-state: grooming`. A report that
cannot be filed yet — its project not on this host, Folio unreachable — is kept with
why, named once in the host log, and tried again every minute. A report that fails a
ticket in testing is not filed as a bug: the ticket is failed through tk, back to
`ready` with the words as the note and the named checks, and the picture replaces its
`before`. A Fail of a ticket that does not exist or is not in testing, or that names a
check past the ticket's `test:` criteria, is filed as a new problem, with a note on its
ticket saying why.

With both `folio` and `report_intake` set, the daemon also pulls the reports web apps drop
in Folio (snag's `docs/report-contract.md` §10.4). It binds a second intake on an
ephemeral `127.0.0.1` port that serves only `POST /snag/v1/reports`, and every minute
lists what Folio holds with the Folio agent token, fetches each held report and posts its
bytes unchanged to that loopback intake with the report-only token. A 202 deletes the
report from Folio, and nothing else does; no answer, a 401, 408, 429 or 5xx leaves it
held, and the puller backs off, doubling the wait up to 15 minutes until a poll is clean;
any other answer marks it refused in Folio with the intake's status and body, and it is
not sent again. Each poll, each report sent and each answer is logged by report id, size,
status and code to `~/.shuttle/report-puller.log`, never a token, the words or the
picture. With either unset, or the loopback port not bound, the puller is off and the
host log says why once.

Once a report is filed as a new problem, the daemon launches the report-triggered agent
(`agents/groomer`) for it, one groom at a time and apart from the filing, which never
waits on it. The run is claimed through the same gate as every other agent's (one run at a
time, the agent's pause, the daily limits), so a paused or capped groomer waits
without spending a report's attempts. It is sandboxed, budgeted and ledgered like any
other, with trigger `report`: it reads the picture, the words and recorded fields, the
project's repository from tk's config, and the checkout the same config names for `snag`,
which draws the screenshot notice and the report sheet, and writes `out/groom.json`. Where
the host has no snag checkout the groom runs on the project's repository alone and its
contract says so; a configured one that is not a directory is also named in the host log.
Shuttle checks that file strictly and rewrites the ticket from it: the title, the why as
its description, the criteria (with their `test:` and `verify:` lines) as its acceptance,
the assumptions as its design, and `report-state: groomed` with `report-groomed-at`.
Nothing else on the ticket changes, and it stays in `backlog`. A groom that fails before
writing the ticket leaves it as filed in `report-state: grooming` and shows as a failed
run in `shuttle status`; one that fails after writing it is recorded from the ticket on
the next pass. A failed groom is tried again every minute, up to three runs per report,
and then named once in the host log. `shuttle groom <report-id>` runs another by hand
whatever the count. Each groom's launch and outcome are logged by report and run id, never
the words, a reviewer's note or the picture.

A person who sends a groomed report to rework with a note has the groomer answer it
(weft-service/v2 §5.8). The note is a round of the report: the ledger keeps it with the
ticket's title, description and criteria as they were reviewed, the ticket goes back to
`report-state: grooming` with the round's id in `report-rework-round`, and the daemon runs the
groomer on the note, that revision and the person's original words. The groomer's start is
written on the ticket before the model is launched, and spends the undo: until then an undo
puts the report back as it was and withdraws the round. A round has three runs of its own
and `shuttle groom <report-id>` runs another. `GET
/v2/tickets/<project>/<slug>/rework-rounds` serves every round, oldest first: the note, the
revision it was made on and the one that answered it. A rework without a note runs nothing
and stays in `rework` until it is returned. The note and the revisions are in no other
response, no event, no log and no ticket field.

Every ticket weft reads carries the report it came from (weft-service/v2 §5.8): its id
and state from the ticket, the person's words, the recorded fields and `sent_at` from the
stored report. A person's move on it — promote, keep, rework, return, close, and undo of
the last of those — is written to the ticket through tk: `report-state`,
`report-rework-at`, `report-decided` and `report-decided-at`, the status where the move
changes it, and `report-undo`, the one move the report holds to undo. Any other change to
those fields spends it. With `report_intake` set, `GET /v2/report-token` hands a weft
client the token for its sender, with `http://<weft.listen>` as the intake's origin;
unset, `report_token` is declared not served.

`POST /v2/tickets/<project>/<slug>/correct` replaces any of a backlog ticket's title,
description and acceptance criteria and marks it ready in one write to tk
(weft-service/v2 §5.11), held to the `updated` the client read. On a groomed report or a
finding nobody has decided it is also the promote, which the report's undo takes back;
on any other ticket a status edit to `backlog` does. Either way the corrected text stays.
The report's words, the pictures, the notes and every field not given stay as they were,
and no log or event carries the text.

Every ticket row also carries what an observer put on it for a person to decide
(weft-service/v2 §5.9): a ticket it reopened, with its notebook entry, the reopen action
and the absent reading's facts and interpretation; or a ticket it opened as a finding,
with the reading that carried the finding. Both are joined from the notebooks the watch
of tk last read, and a ticket whose entry no held notebook records carries none. A
finding takes a report's moves on a report's fields, groomed from its opening. A
person's decision on a reopen — leave it done, send it to Ready, and undo of the last —
is written to the ticket through tk: its status, and `reopen-decided` and
`reopen-decided-at`, which an undo clears while the ticket holds the status the move
left.

`release_root` (optional) is the directory weft's Studio builder writes its release
to. When set, the service serves its regular files read-only at
`/releases/weft/<file>` (e.g. `manifest.json`), behind the same bearer token as
`/v2`; no listing, and nothing outside the root, symlinks included.

`repositories` binds each hosted tk project to its checkout. A binding that is
not a path directly under `/Users/Shared/weft/repos`, where agent users can
reach it, or that is under the operator's home, refuses the load, naming the
path. Load checks the spelling only: agents can write `repos/`, so what is on
disk there never stops shuttle starting; the catalog checks each checkout on
every read and reports a missing, symlinked or foreign one unavailable. tk's `config.yaml` still
decides which projects exist and holds their tickets, but its paths are never
used: a tk project with no binding here is unavailable (`no_binding`), and
project terminals open in the bound checkout. The daemon reads `config.json`
at start, so restart it after adding a binding.
`shuttle weft bind <origin-url>` does all of it: it runs
`scripts/agent-users/provision-checkout.sh <origin-url>`, which clones and
protects the checkout, adds the binding once the daemon's loader passes the
edited file, restarts the daemon while nothing runs and reports the project from
`/v2/projects`; `shuttle weft unbind <project>` removes a binding the same way
(`docs/agent-users.md`). A v2 run's first segment fetches origin and
fast-forwards the hosted checkout's default branch before it provisions a
worktree (weft's `WorktreeProvider.syncDefaultBranch`), so a push from
elsewhere needs no manual pull. A v1 segment or a resume does not sync. A
checkout that is off its default branch, has tracked changes, or is ahead of or
diverged from origin refuses the launch.

```sh
./shuttle run daily --dry-run
```

A dry run gathers real local inputs and writes `run.json`, `inputs/*.json`, and
`prompt.md` under the printed `runs/daily/<run-id>/` directory. It calls no model,
sends no email, and writes no ledger row. `--slot YYYY-MM-DD` selects a past slot
in the agent's trigger timezone; the report covers the preceding day. See the
[daily manifest](agents/daily/agent.json) and [prompt](agents/daily/AGENT.md).

## Inspect and debug

```sh
./shuttle status
./shuttle runs --agent daily -n 20
./shuttle show RUN_ID
./shuttle clients
```

`status --json` prints the status as one JSON object for another program to read.
`clients` lists the Weft apps that connect to this host and the build each runs, with
`--json` as well, which adds whether each client and the `weft-worker` meet what this
build and a waiting release need; `clients forget DEVICE` removes a retired one.
Replace `RUN_ID` with a row printed by `runs`. These commands inspect the ledger
at `<state-root>/runs.db`; they do not list dry runs. Dry-run failures name the
provider, and its partially written run directory contains the inputs gathered
before the failure. CLI errors and scheduler decisions go to stderr. A foreground
`daemon` does not create `daemon.log` itself; the installed launchd job redirects
both stdout and stderr there.

[The release notes](docs/releasing.md) describe how a release is cut and how the
updater installs one without killing running work. [The sandbox notes](docs/sandbox.md) describe the runtime boundary and its measured
behavior. [The agent-user notes](docs/agent-users.md) describe the macOS users hosted
agents run as, how to provision them, and what that boundary does not protect.
[The observer contract](docs/observer-contract.md) describes the shared
question, evidence, assessment, and action records. The phase-one design includes
remaining work as well as implemented components.
