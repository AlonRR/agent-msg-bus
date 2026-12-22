# Safe automatic update of the broker

Status: approved design, 13 Dec 2026. The repository's side (the scripts and tests named below) is
built; the host's side (timer, wrapper, state directory, alert) is built by the host's operator session
from section 8. Nothing here changes a flag, a token, a unit or the database by itself.

This file names no deployment. "The broker container" is where the broker runs, "the build container"
is where the release is built and tested, "the host" is the machine that runs the timer, "the host's
operator session" is the session that owns that machine, and "the owner" is the person whose signature
makes a release.

Claims are labelled **measured** (read in code, or run), **relayed** (taken from the owner's brief or
from deployment notes, not re-checked) or **inferred** (reasoning).

## 1. Decisions

The owner's decisions, 13 Dec 2026, under this repository's decision IDs (the design's own numbers in
brackets).

| ID | Decision |
|---|---|
| D81 (a) [D1] | Unattended, timer-driven **patch** upgrades, inside the guards below. Flag changes, tokens, deletions beyond D85 and downgrades stay the owner's. |
| D82 (a) [D2] | A **minor** release is automatic only when its signed tag message has the line `Broker-update: auto`, and then after 72 h. Otherwise it waits for a yes. |
| D83 (a) [D3] | The soak is **24 h for a patch, 72 h for a minor**. |
| D84 [D4, D7] | "Any time, any day." Every weekday is allowed. Read together with D88: the time of day is not free. |
| D88 | **The update never runs in quiet hours, 22:00-09:00.** The run window stays configurable (section 6); the defaults are every day, start 09:00-20:00, swap not after 21:00, so that a rollback also ends before 22:00. |
| D85 (y) [D6] | The job may delete its own `backup-pre-*` directories and `<bin>.pre-*` files beyond the newest 3, and nothing else. |
| [D8] | The client guard (a client's `self-update` refuses a build whose minimum broker version is above the broker's) was built and released in 0.5.1 and is not part of this work. |
| [D9] | The rehearsal's few seconds of extra downtime, inside the single stop, are accepted. |
| [D10] | An empty pin means: patches only within the installed minor (see section 7 for how that meets D82). |
| [D11] | A failed version is never retried until the owner clears it. |

## 2. What exists, and what this adds

`scripts/swap-broker.sh <binary> <sha256>` already swaps a build in safely by hand (section 7 of
`docs/operations.md`): hash and "runs here" check, rollback names that must be free, a cold copy of the
three database files, rename aside, start, wait for `/health` to report the new version, put the old
binary back otherwise. It never restores the database and never touches the unit. This work adds, in
this repository, everything an unattended run needs that a person supplied by judgement:

| Script | What it is for |
|---|---|
| `scripts/swap-broker.sh` (extended) | the rehearsal on a copy, the command-line and unit assertions, a caller's smoke command, the post-swap copy on exit 2, retention, one result line, an optional window check |
| `scripts/check-release.sh` | is this tag a release the broker may move to: a verdict and a reason |
| `scripts/broker-roundtrip.sh` | does the broker write: send, read, ack and forget between two test addresses |
| `scripts/run-window.sh` | may a run start, or a swap begin, now |
| `scripts/downgrade-check.sh` + CI job `downgrade` | can the previous release's binary open a database this build wrote |
| `tests/schema_additive.rs` | the store's open path only adds |

Each has tests (`scripts/test-*.sh`, run by `cargo test` on Linux through `tests/release_scripts.rs` and
`tests/swap_broker.rs`).

## 3. Findings that shape the design

### 3.1 An older binary can open a newer database, so the rollback is the binary alone

There is no schema version. The schema changes by guarded additive statements on every open: `CREATE
TABLE IF NOT EXISTS`, and `ALTER TABLE ... ADD COLUMN` after a `pragma_table_info` check, every added
column nullable or with a `DEFAULT` (`src/store.rs`, `Store::open`) **[measured]**. An older build that
opens a newer database sees columns and tables it never names, and its own inserts still satisfy the
constraints.

That was argued from the SQL; it is now **tested**:

- `tests/schema_additive.rs` fails if the open path contains `DROP`, `RENAME`, `ALTER COLUMN`, `DELETE
  FROM` or an unguarded `CREATE`, if an added column is `NOT NULL` without a default, or if a new column
  in an original table is required; and it opens an old-schema database under the current code.
- The CI job `downgrade` builds the previous release tag, then runs `scripts/downgrade-check.sh`: the
  current build serves a fresh database and a round trip passes, the previous build serves the same
  file and a round trip passes with its own client, and the current build opens it again. (Checked
  locally under WSL with a v0.5.0 build as "previous": passes.)

Because the storage may change in a patch (`CHANGELOG.md`, version rules), this applies to every release.
Known data-level hazards, not schema ones (**measured**, `docs/operations.md`): below 0.4.37 the `timers`
table is kept but never fired, and fires at once on roll-forward; a drained address stays aliased to its
repo until it subscribes again. Both matter only if drain was on, which this path never turns on.

So: rollback = put the old binary back and keep the migrated database. Restoring `backup-pre-<v>` is for
a binary that cannot open the file, or a damaged file, and is a person's decision.

### 3.2 `/health` proves liveness, not writability

`/health` returns a fixed JSON (`src/server.rs`) **[measured]**. A broker whose data directory is read-only
answers it. "Healthy" therefore includes a write round trip (`scripts/broker-roundtrip.sh`).

### 3.3 What "verified release" can mean

The tag is annotated and SSH-signed **[measured]**. The release assets are not signed: `release.yml`
uploads the binary and its `.sha256` from the same workflow, so the hash proves transfer, not origin.
Only the signature on the tag ties a build to the owner. So the deployed binary is **built from the
verified tag in the build container**, never taken from the release assets.

### 3.4 A restart applies anything pending in files read only at startup

`tokens.json` is read once at start. An unattended restart would apply a pending edit, and under
`enforce` a wrong key name locks a machine out. The same holds for a unit or drop-in that was changed and
not reloaded. The host's pre-restart hazard check (section 8, step 6) fails closed on both.

### 3.5 The clients' own update is separate

`self-update` (0.5.1) installs the latest GitHub release, with the guard against a build that needs a
newer broker than the one that answers. The broker moves first or together, never after: the wire
contract is frozen across patches, and a 0.5.0 client keeps the repo address until both broker and relay
report 0.5.0 or later, so a broker ahead of its clients is safe. The auto-update never restarts relays.

## 4. Principles

1. Only the owner's signature creates a release the machine acts on. The automation verifies and builds;
   it never signs, tags, pushes, or edits flags, tokens or the unit.
2. Every step that looks irreversible is first done on a copy.
3. The default on any doubt is: do nothing, keep the running broker, tell the owner. A failed version is
   never retried until cleared (D11).
4. Everything runs inside the allowed window (D88), the rollback included.

## 5. What the scripts do

### 5.1 `scripts/swap-broker.sh <binary> <sha256>`

Behaviour for a person is unchanged; the additions are **off unless their variable is set**, except the
result line, which is always printed (it is the last line, after everything a person reads).

| Setting | Default | Effect |
|---|---|---|
| `AMB_REHEARSE=1` | off | After the cold copy, with the service stopped: copy the backup to a scratch directory inside the data directory; start the **new** build on the copy (loopback, a free port, `--insecure-no-auth`), require `/health` to report the new version and the smoke command to pass, stop it; then start the **old** build on the copy the new one opened, same checks. Any failure: the scratch is removed, the old broker is started again, nothing is swapped, exit 1, `status=aborted`. The production database is never read or written by the rehearsal. |
| `AMB_ASSERT_UNCHANGED=1` | off | Before the stop: record the hash of `/proc/<MainPID>/cmdline` and of `systemctl cat <unit>`; unreadable means refuse, before anything is stopped. After the new build reports its version: both must be byte-identical, else rollback. This is what makes "an update turned `--drain-after` on" impossible to miss. |
| `AMB_SMOKE_CMD='...'` | none | Run with `bash -c` and `AMB_SMOKE_PHASE` (`rehearsal-new`, `rehearsal-old`, `postswap`, `postrollback`), `AMB_SMOKE_HEALTH` (host:port) and `AMB_SMOKE_VERSION`. Exit 0 passes. Failing in a rehearsal aborts; failing after the swap rolls back; failing after the rollback is exit 2. `AMB_SMOKE_TIMEOUT`, default 60 s. |
| `AMB_KEEP=n` | 0, meaning remove nothing | After a good swap only: keep the newest `n` of `<data>/backup-pre-<x.y.z>` and `<bin>.pre-<x.y.z>` (by version, never by date; never the one just made) and remove the rest. `.failed-*`, `postswap-*` and any other name are never touched. Not a number: refused. |
| `AMB_ENFORCE_WINDOW=1` | off | Before anything is stopped, refuse unless `scripts/run-window.sh swap` says open. |
| `AMB_PROC` | `/proc` | Where to read the command line (the tests point it at a fake). |

Always: the rollback names also include `<data>/postswap-<v>` (an existing one refuses, like the others).
On **exit 2**, the database as it stands is first copied to `<data>/postswap-<v>/` (the service is stopped
first), so mail the new build accepted before it failed can be replayed by hand; the restore command the
script prints would overwrite it. A clean rollback makes no such copy.

**The result line**, last, one line, values that are not known are empty:

```
AMB-RESULT status=<s> exit=<n> from=<v> to=<v> rehearsal=<off|passed|failed> asserts=<off|passed|failed|not-run> smoke=<off|passed|failed> backup=<path> postswap=<path> reason="<one line>"
```

| `status` | `exit` | Meaning | Production touched? |
|---|---|---|---|
| `swapped` | 0 | the new build serves and every assertion and the smoke command passed | yes, as intended |
| `refused` | 1 | a check before the stop failed (hash, runs here, names taken, window, unreadable command line) | no |
| `aborted` | 1 | stopped, then the rehearsal failed or the copy failed; the old build was started again and answers | stopped for seconds |
| `rolled-back` | 1 | the swap happened, a check failed, the old build is back and passes `/health` and the smoke command | restarted twice |
| `needs-person` | 2 | the old build did not come back healthy, or it answers `/health` but the smoke command fails on it; `postswap` names the kept copy | yes; a person decides |

### 5.2 `scripts/check-release.sh <repo> <tag> <allowed-signers> <installed-version> [options]`

A pure verdict. Checks in order, the first that fails decides: hold; the name is plain `vX.Y.Z` (a
pre-release suffix is skipped); strictly newer than installed (never equal, never older, so a downgrade
cannot be proposed); not in the failed list; not above a non-empty pin; the tag is **annotated**; its
**SSH signature verifies** against the allowed signers; its commit is an **ancestor of the main ref**;
`Cargo.toml` at the tag says the tag's version; the tag object equals the one recorded on first sight; a
**minor** has the exact line `Broker-update: auto` in the signed part of the message; the soak has passed
(from the later of the tagger date and first sight).

Options: `--main-ref` (default `origin/main`), `--now <epoch>`, `--first-seen <epoch>`, `--recorded-oid
<oid>`, `--failed "<tags>"`, `--pin <version>` (`--pin ""` is the empty pin), `--hold`,
`--patch-soak-hours` (24), `--minor-soak-hours` (72).

Output: `VERDICT <word> <reason> [class=patch|minor tag_oid=<oid> tagged=<epoch> eligible_at=<epoch>]`.

| Exit | Verdict | Wrapper's action |
|---|---|---|
| 0 | `eligible` | go on |
| 10 | `wait` | soak not met; record first sight; say nothing |
| 11 | `skip` | nothing to do (hold, pre-release, not newer, failed, above the pin, no such tag); say nothing |
| 12 | `needs-owner` | a minor not marked `Broker-update: auto`; tell the owner once, do not update |
| 20 | `alarm` | unsigned, lightweight, wrong key, off main, moved, `Cargo.toml` disagrees: tell the owner |
| 64 | usage | the wrapper is wrong; alert |

### 5.3 `scripts/broker-roundtrip.sh <machine>`

Registers `<machine>/amb-selftest-a` and `-b`, sends a fresh body from a to b (two addresses, so a broker
without self-delivery passes too), reads it back on b and checks body and sender, acks it, checks nothing is
unread, and forgets both, on success and on failure. `<machine>` must be one the token acts for. Settings:
`AMB_CLI`, `AMB_URL` (or, as the swap script's smoke command, `AMB_SMOKE_HEALTH` is used as the URL),
`AMB_TOKEN`, `AMB_CA_FILE`, `AMB_RT_TIMEOUT`. Output one line, `ROUNDTRIP ok sent=<id>` or `ROUNDTRIP
fail step=<step> reason="..."`; exit 0 or 1 (64 usage). The token is never printed. Run it once per route
(directly, and through a TLS front if there is one) by setting `AMB_URL`.

### 5.4 `scripts/run-window.sh start|swap`

`WINDOW ok` (exit 0) or `WINDOW closed <why>` (exit 1); 64 for a bad setting. Settings, all from the
environment: `AMB_WINDOW_START_NOT_BEFORE` (09:00), `AMB_WINDOW_START_NOT_AFTER` (20:00),
`AMB_WINDOW_SWAP_NOT_AFTER` (21:00), `AMB_WINDOW_DAYS` (ISO weekdays, default `1 2 3 4 5 6 7`),
`AMB_WINDOW_TZ` (a zone name such as `Area/City`, never an offset; default the host's own). `swap` also
refuses before the start-not-before time. The defaults make D84 and D88 true together; the owner can
narrow them without a code change.

### 5.5 `scripts/downgrade-check.sh <current binary> <previous binary>`

See 3.1. CI chooses the previous release as the newest plain `vX.Y.Z` tag reachable from the commit's
parent.

## 6. When it may run (D84, D88)

Quiet hours, 22:00-09:00, are closed to the update: no run starts, no swap begins and, by the swap limit
of 21:00, the rollback that a failed swap makes is over before 22:00. The reasoning from the design:
"no cycle starts inside the window" is not the same as "nothing runs in it", so the swap limit is sized
from the measured build-plus-test time plus the rollback, which the host's operator supplies. Any day of
the week is allowed (D84). All four bounds and the weekdays are settings of `scripts/run-window.sh`
(5.4), and `swap-broker.sh` can enforce the swap bound itself (`AMB_ENFORCE_WINDOW=1`).

The timer, on the host: `OnCalendar` with the zone written as a zone name, not an offset;
`Persistent=false`, so a host that was off at the time does not fire a catch-up in the small hours (the
wrapper also asks `run-window.sh start`); `RandomizedDelaySec` clamped to 600 s; verified with
`systemctl list-timers` next-elapse, not by the file. The host's local time, not a container's.

## 7. Release classes, soak, pin, hold

- **Class** comes from the version numbers only: patch is `0.x.y` to `0.x.z`; minor is any change of
  major or minor, which by the version rules in `CHANGELOG.md` is a wire or address-derivation change.
- **Soak:** 24 h for a patch, 72 h for a minor, from the later of the signed tagger date and first sight
  (D83). It is a veto window for the owner to notice a bad release, not a way to let clients go first.
  A later tag restarts the choice: the job takes the newest eligible one.
- **The tag directive.** In the owner's signed tag message, a line that is exactly `Broker-update: auto`
  makes a minor eligible after 72 h. Any other value, or no line, means manual, which is the default. A
  patch needs no line. A release that should not be automatic, such as the first with a new address scheme,
  simply omits it.
- **Pin:** the file `pin` holds a version; the job never goes above it (`--pin`). A pin equal to the
  installed version means "stay here". **The empty pin** (D10) means patches within the installed minor,
  and a minor is moved to only by the owner's explicit `Broker-update: auto` or by raising the pin. In
  `check-release.sh` that is this: a non-empty pin is an upper bound that wins even over the directive;
  with an empty or absent pin the directive alone lets a minor through. (This is one reading of D10 and
  D82 together, and it means they agree rather than add a second gate. If the owner wants an empty pin to
  block a directive-marked minor as well, that is a one-line change.)
- **Hold:** the file `hold` stops the next run from any session with one command, and works while the
  broker is down (`--hold`; also re-checked immediately before the stop). So does disabling the timer.
- **Failed:** a version that failed (aborted in the rehearsal, rolled back, needs-person) goes in the
  failed list and is skipped until the owner clears it (D11).

## 8. The host's wrapper: exactly what to call, in order

The host owns the timer, the lock, the state directory (`last-seen`, `failed`, `hold`, `pin`, soak
records), the allowed-signers file (the owner's key only), the forge fetch route, the build container,
the self-test token and the alert. Between the numbered calls it does its own work, marked **host**.
Every step that fails ends the run and tells the owner, except where the table says quiet.

1. **host:** take a lock (`flock`) so a manual swap and the job cannot overlap.
2. `scripts/run-window.sh start`, with the window settings in the environment. Exit 1: stop, quiet.
3. **host:** if `hold` exists, stop. Read the installed version from the broker's `/health`
   (`"version"`). Fetch the tags and `main` from the forge into a clone.
4. For each plain `vX.Y.Z` tag, newest first, until one is `eligible`:
   `scripts/check-release.sh <clone> <tag> <allowed-signers> <installed> --main-ref origin/main --first-seen <epoch from state> --recorded-oid <oid from state> --failed "<failed tags>" [--pin <pin file contents>] [--hold]`.
   Act on the exit status by the table in 5.2. Record first sight and the tag object id for a tag seen
   for the first time (the line's `tag_oid` and the current time). Nothing `eligible`: stop.
5. **host:** the archive of the tag (`git archive --format=tar --prefix=amb/ <tag>`) with its hash taken
   from two clones.
6. **host:** pre-restart hazards on the broker container, read-only, fail closed: `tokens.json`, the unit
   or a drop-in newer than the service's start time; the unit needing a `daemon-reload`; free space on the
   data volume below 3 times the three database files; a `backup-pre-<v>` or `.pre-<v>` for the candidate.
7. **host:** in the build container, never the broker container: the archive in, hash checked, `cargo test
   --locked` saved to a file, `cargo clippy --all-targets -- -D warnings`, `cargo build --release
   --locked`. All required: exit 0, zero failed, the number of tests run not below the count recorded for
   the last accepted release, the Linux-only `swap_broker` test among them, **no retry** (a failure,
   a flaky one included, ends the run). `--version` equals the tag; the binary's glibc requirement no
   newer than the broker container's.
8. **host:** `serve --help` on the installed and the new binary, diffed; any difference (a new default,
   a changed option) ends the run for the owner, because a changed default alters the configuration
   without anyone editing a flag.
9. **host:** carry the binary to the broker container; its hash is recomputed there.
10. **host:** `scripts/run-window.sh swap` once more (or rely on `AMB_ENFORCE_WINDOW=1` below), and look
    for `hold` again.
11. On the broker container, as root:

    ```
    AMB_REHEARSE=1 AMB_ASSERT_UNCHANGED=1 AMB_KEEP=3 AMB_ENFORCE_WINDOW=1 \
    AMB_SMOKE_CMD='scripts/broker-roundtrip.sh <test-machine>' AMB_TOKEN=<the test machine's token> \
    [AMB_BIN=... AMB_DATA=... AMB_UNIT=... AMB_HEALTH=... AMB_WAIT=...] [window settings] \
    scripts/swap-broker.sh <binary> <its sha256>
    ```

    `<test-machine>` is a machine the token acts for. The smoke command runs against the rehearsal
    copy (no token needed there), and against the real broker after the swap and after a rollback. Read
    the **last line**, `AMB-RESULT`, not the exit code alone (5.1): `swapped`, `refused`, `aborted`,
    `rolled-back`, `needs-person`. The script's other lines are the log; keep them.
12. **host:** after `swapped`, the same round trip from the host, through the path clients use, once
    direct and once through the TLS front if there is one (`AMB_URL=<route> scripts/broker-roundtrip.sh
    <test-machine>`). Optional, notify-only: the count of subscribed addresses returns to the pre-swap
    count within a few minutes (relays re-subscribe by themselves).
13. **host:** by `status`:
    - `swapped`: record the version, the tag object id and the test count; keep the log.
    - `refused`: nothing changed; not a failed version (unless the reason is a name already taken, which
      needs the owner).
    - `aborted`, `rolled-back`: add the tag to the failed list; the old build is serving.
    - `needs-person`: add to the failed list and alert out of band (the bus may be the thing that is
      down). The message names the restore command the script printed and `postswap`.
14. **host:** notify either way (section 9). Retention already ran inside step 11 (`AMB_KEEP=3`, D85).

A `--dry-run` of the wrapper (steps 1-9 and 11 with `AMB_ENFORCE_WINDOW=1` and no binary swap) on a
weekday inside the window is the suggested first proof, then one supervised patch, then the timer.

## 9. Notification

- **Success:** a bus message (kind `fyi`) to the owner's session and to the repo address: version before
  and after, tag object id, test count ("N of N passed"), backup path, round-trip result, the next soak
  candidate if any; sent after the round trip, retried for a few minutes while relays reconnect.
- **Failure with the old build back:** the same, with the failing step, the log tail and "old build
  healthy again".
- **The bus is down** (`needs-person`, or the script crashes): the host's existing out-of-band alert (the
  owner picks the channel). It names the restore command and the `postswap` copy.
- **A dead-man check:** a last-run record, and a second small timer after the start cut-off that reports
  "no completed run today" only on days a candidate was eligible.
- Nothing on a public page and no hostnames, addresses or tokens in any message.

## 10. Failure matrix

| Stage | What fails | Result | Production touched? |
|---|---|---|---|
| 2-5 | window, hold, tag not signed, off main, moved, soak | stop, quiet or alarm | no |
| 6 | pending token or unit change; low disk | stop, ask the owner | no |
| 7-8 | a test, clippy, glibc, version, defaults diff | stop, owner; never retried | no |
| 11 (before the stop) | hash mismatch, binary will not run, window, unreadable command line | `refused` | no |
| 11 (rehearsal) | migration or old-opens-new fails on the copy | `aborted`, old build restarted | stopped for seconds |
| 11 (after the swap) | `/health`, command line, unit text, smoke command | binary rollback, smoke again, `rolled-back` | restarted twice |
| 11 (rollback) | the old build does not return, or cannot write | `needs-person`, `postswap` kept | yes; a person decides |

## 11. Open facts and what is not here

- The build-plus-test duration, which sizes the 21:00 swap limit: the host's operator measures it.
- Whether the build container runs all day or is started per use (starting it reaches the server, so it
  counts toward the window).
- Whether the host's own pre-flight already covers steps 6 and 8.
- The out-of-band alert channel for a dead bus.
- The first release marked `Broker-update: auto` should be a minor the owner has read; the one that
  introduced session addresses was deliberately manual.
