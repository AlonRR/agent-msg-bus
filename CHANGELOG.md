# Changelog

All notable changes to `agent-msg-bus` are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/), and the project follows
[Semantic Versioning](https://semver.org/).

**The version lives in `Cargo.toml` and nowhere else.** `--version` reads it through clap's
`version` attribute, and `src/main.rs` carries a unit test asserting the two agree — so the only way
the binary can lie about which build it is, is a tag that does not match. Releasing is:

1. Move the `[Unreleased]` entries under a new dated heading.
2. Bump `version` in `Cargo.toml` to match that heading.
3. `cargo test` — the version test is part of it.
4. Commit, then `git tag -a vX.Y.Z -m "vX.Y.Z"` (SSH-**signed**, `git tag -s`: the automatic broker
   update acts only on a signed annotated tag on `main`), then push the branch **and** the tag. For a
   **minor** release the owner wants the broker to take unattended, add the line `Broker-update: auto`
   to the tag message (a line of its own, after a blank line); with no such line, or `Broker-update:
   manual`, a minor waits for the owner's yes. A patch needs no line. See
   [docs/broker-auto-update.md](docs/broker-auto-update.md).
5. Move the `release` branch to the tag, fast-forward only: on GitHub the release workflow does it; on
   any other remote, `git push <remote> vX.Y.Z^{commit}:refs/heads/release`. Machines that follow
   the mod's latest release (claude-code-mod/README.md) read that branch. A change to the mod bumps
   `version` in `claude-code-mod/.claude-plugin/plugin.json`, or they keep their cached copy.

While the major version is 0, the **minor** bumps for a change every deployed client has to be
updated for. That is two things, not one: a breaking change to the **wire contract** (the `/sub`,
`/send`, `/register` and `/ack` shapes clients bind to), **or a change to how addresses are
derived** — because a session whose name changes is as unreachable to its peers as one whose
protocol changed. Everything else bumps the patch. The storage behind the wire contract is
explicitly not part of it and can change in a patch.

## [Unreleased]

## [0.5.8] - 2026-12-28

### Added

- **A local outbox.** A plain `send`, and a job's end and match messages, are saved on the machine
  when the broker cannot be reached, and delivered in order when it is back, by the relay or by the
  next `send`. `send` then exits 0 and prints `held-<key>`; `send --no-hold` (or `AMB_NO_HOLD=1`,
  which `scripts/broker-roundtrip.sh` sets) keeps the old exit 1.
  A 502, 503 or 504 from a gateway counts as the broker not answering. A refused token (401) keeps
  everything held and fails the send. `agent-msg-bus outbox` lists what is held, was refused or cannot
  be read, and `outbox drop <id>` removes one. Signed sends, timers, reminders and replacements are
  not held. The broker is unchanged.

### Changed

- A plain `send` now always carries a repeat key, one it makes itself when given no `--key`, and the
  advice about an unregistered `--from` is printed after the send rather than before it.

### Fixed

- **Inbox mod 0.5.1: mail that arrives after an interrupted turn is no longer forgotten.** Claude Code
  drops a plugin's prompt after an interrupt until the person sends input. The mod had already
  recorded the message as woken for, so it never tried again. It now takes that record back and wakes
  for what is still unread when the next turn ends. Nothing wakes the session before that.

## [0.5.7] — 2026-12-25

### Fixed

- **A session could not read or ack its own mail where the repo address was never registered.**
  `read --unread` and `ack` of a session address also ask for the repo's shared mailbox, and its 404
  failed the whole command. A session registers only its own address, so this was any repo whose
  shared address nobody had used. The client now takes that answer as an empty mailbox; an
  unregistered session address is still refused.
- **`read --unread` of an unregistered address no longer says "Refusing to ack".**

## [0.5.6] — 2026-12-23

### Fixed

- **`/peers` and `/pending` read the message table once per request.** Each went over it once for
  every registered address, and every `watch` asks `/peers` every five minutes, so an idle broker
  kept re-reading its whole database. The replies are unchanged, and so is what is unread; no schema
  or client change. If the count itself fails, `/peers` still lists the roster with `pending` 0, now
  on every row and not only the rows that failed.

### Changed

- **A message to your own address is delivered.** When `--to` is exactly `--from`, the message is
  pushed, listed by `read --unread`, counted, acked and receipted like any other. A wildcard or a
  group that only matches the sender still skips it. What an older broker stored stays unseen: a new
  nullable column, `messages.to_self`, marks only what is stored from now on, and an older build
  opens the same database.
- **A delayed send to yourself may be of any kind**, not only `timer`.
- **`job run` and `job watch` accept `--to` equal to `--from`** when the broker's `/health` says
  `self_delivery`; with any other broker, or one that cannot be asked, they refuse as before.

## [0.5.5] — 2026-12-21

### Fixed

- **A message sent while a socket was connecting could arrive twice.** `/sub` claims the address
  before the upgrade, and the socket read its backlog after it, so mail sent in between was both
  replayed and pushed live. The socket now remembers the ids it replayed and skips the live copy.
  A message that was not in the backlog is still pushed.

## [0.5.4] — 2026-12-20

Everything new here is off, or unused, until the broker is started with its flags or a client asks for it.

### Added

- **Broadcast groups, send lists and their requests (docs/broadcast-groups.md).** `group/<name>` is
  an address whose members the owner lists with `group add|remove|list` at the broker's host, on the
  database file, seen by the running broker at once. A send to it reaches the members as they were
  when it was sent (the reply says `"group": true`, and the client fails without it); an unknown or
  empty group is refused and nothing is stored. `group/` is a reserved machine name: a `tokens.json`
  with it ends the start, and nothing registers, subscribes, migrates or sends as it.
  `serve --limit-sends <machine>` limits that machine's token to the recipients on its senders' lists
  (`send/<sender address>`): 403 and nothing stored on `/send`, `/replace` and `/timer`, a timer checked
  again when due, `peers` cut to what it may reach, and the token held to its own machine's addresses
  and mail. Such a sender may still answer a mailbox that wrote to it, by `reply_to`, 5 times per
  message and for 7 days. `GET /list?addr=<sender>` answers one sender's list to a token of its
  machine. `group request join|leave|add|remove` stores a request (`/list/request`, bound to the
  token's machine); `serve --requests-to <address>` sends a notice for each new one.
  `group approve <id> --expect "<list> <action> <entry>"` and `group refuse <id>` decide it at the
  host only (no route approves), and the broker sends the asker the answer. The `--requests-to`
  address is also told once of every entry that appears on a group or send list, with the request that
  asked for it or that none did, so an approval the owner never saw is noticed. The database gains three
  tables and one nullable column; an older broker opens it and stores group mail for nobody.
- **A repeat key on sends: `send --key`, the field `key` on `/send`.** A sender whose answer was lost
  can send again with the same key: the broker answers with the first message's id and stores,
  pushes and receipts nothing new. The same key with different content is refused (409). The reply
  says `"key": true` when the key was honoured, and the client fails without it, because an older
  broker ignores the field. A signed send with a key is signed over a version 2 encoding that
  covers it; every other signature is unchanged. Sends without a key behave as before. The database
  gains one nullable column, which an older build ignores.
- **A limit on whose mail a token reads: `serve --read-binding warn|enforce` and
  `--read-enforce <machine>`.** Any valid token could read any mailbox, list every machine's
  undeliverable mail and retire every machine's stale addresses. Enforced, `/messages` and
  `/timers` refuse another machine's address (403), and `/orphans` and `/prune` cover only the token's own machine.
  The default, `warn`, changes no answer and logs each such read; `--read-enforce` enforces for one
  machine's token alone. The broker's service needs a flag for any of it to be enforced
  (docs/operations.md).

### Fixed

- **An aborted broker update now waits for the old broker to answer** (`scripts/swap-broker.sh`). It
  restarted the old build and reported `aborted` without looking, so a broker that did not come back was
  reported as serving; that is now `needs-person`, exit 2.
- **A failed check in `scripts/test-swap-broker.sh` prints what the swap script last said.**

## [0.5.3] — 2026-12-17

### Fixed

- **The broker's release scripts are executable in git.** `check-release.sh`, `run-window.sh`,
  `broker-roundtrip.sh`, `downgrade-check.sh` and their tests were committed without the executable
  bit, so on Linux every call between them failed, and 0.5.2 fails its own tests in a clean checkout.
  The automatic broker update therefore could not build it.

### Changed

- **The test suite leaves nothing in the temp directory**, also when a test fails. One full run used to
  leave about 415 `amb-*` entries.
- **The self-update tests share one copy of the binary** instead of one per fake server, which held
  4.1 GB on Linux and was killed on a build host with 4 GB.

Client, relay and broker behave exactly as in 0.5.2.

## [0.5.2] — 2026-12-13

### Verified self-update (D90 (a))

- **`self-update` from GitHub proves the release before installing it.** The release tag must be an
  annotated tag with an SSH signature by the owner's key pinned in the binary
  (`src/provenance.rs`), checked locally with `ssh-keygen -Y verify`, not by GitHub's `verified`
  flag; and `gh attestation verify` must find a build attestation from this repository's
  `release.yml` on `refs/tags/<tag>` for the commit the signed tag names. Either unproven: nothing
  is installed, logged `failed: <reason>`. `gh` or `ssh-keygen` missing, or `gh` not logged in
  (it asks for a login even for a public repository): `skipped: ...`, tried again in 6 hours.
  New config key `update_signers` (an `allowed_signers` file) for key rotation; `AMB_GH` and
  `AMB_SSH_KEYGEN` for tests. **A machine now needs `gh` logged in and `ssh-keygen`**
  (docs/usage.md).
- **The release workflow attests each binary** (`actions/attest-build-provenance`, with
  `id-token: write` and `attestations: write`). Releases before the first one built with this step
  carry no attestation: a client with this change refuses to update to them.

### Automatic broker update, the repository's side (docs/broker-auto-update.md)

- **`swap-broker.sh` can rehearse and check itself.** Off unless set: `AMB_REHEARSE=1` proves the new
  build, then the old build, on a copy of the database before the swap; `AMB_ASSERT_UNCHANGED=1`
  requires the running command line and the unit text to be the same after; `AMB_SMOKE_CMD` is a
  caller's write check run in the rehearsal, after the swap and after a rollback; `AMB_KEEP=n` keeps
  the newest n backups and rollback binaries after a good swap; `AMB_ENFORCE_WINDOW=1` refuses outside
  the run window. On exit 2 the database as it stands is kept as `postswap-<v>`. The last line printed
  is now always one `AMB-RESULT` line for a program to read.
- **New scripts.** `check-release.sh` (a verdict on a tag: signed, annotated, on main, version equal,
  not moved, soak, pin, hold, and `Broker-update: auto` for a minor), `broker-roundtrip.sh` (does the
  broker write), `run-window.sh` (configurable run window, default 09:00-20:00 start, 21:00 swap
  limit, every day), `downgrade-check.sh`.
- **Tests.** `tests/schema_additive.rs`: the store's open path only adds, and an old-schema database
  opens with its rows. CI job `downgrade`: the previous release's binary opens a database this build
  wrote, and passes a round trip. The release steps above gain the `Broker-update:` tag line.

## [0.5.1] — 2026-12-13

### Automatic updates

- **`self-update` reads the latest GitHub release by default.** With no explicit source
  (`--from`, `AMB_UPDATE_SOURCE`, `update_source`), it downloads the platform asset and its
  `.sha256`, checks the hash, requires the binary's `--version` to equal the tag, and installs by the
  rename-aside only if newer; never a draft, a prerelease or a downgrade. 403/429 do nothing.
  `update_repo` in the config names another repository. New `ring` entry in Cargo.toml (SHA-256),
  already built as rustls's provider.
- **Every `--auto` attempt is logged and the bad ones are shown.** One line per attempt in
  `self-update.log` in the install folder (UTC time, outcome, source; last 200 lines kept), and
  `whoami` (text only) prints the last line when it is a held-back or failed one under 7 days old.
- **The SessionStart hook starts it, detached.** `self-update --auto` runs at most once per 6 hours per
  machine (`auto-update.stamp` in the install folder) under `auto-update.lock`, with no stdio in
  common with the hook, so it adds nothing to the hook's deadline and cannot fail it. Off:
  `AMB_AUTO_UPDATE=0` or `"auto_update": false`, which also stops the GitHub source.
- **The relay restarts itself onto a newer installed build**, every 10 minutes checked, at a quiet
  moment (30 s with no frame forwarded, at most 10 minutes). Linux `exec`s in place; Windows starts the
  successor hidden with `AMB_RELAY_SUCCESSOR=1` (it retries the bind), waits for its `/health`, and
  exits, or takes the port back if the successor does not come up. Logged to the relay's log. Off:
  `AMB_RELAY_SELF_RESTART=0` or `"relay_self_restart": false`.
- **The mod can follow the latest release**: the release workflow moves a `release` branch to each tag
  (fast-forward only); the mod README has the per-machine steps.
- **Clients never get ahead of the broker on a minor version.** `self-update`, from any source,
  installs a build whose major.minor is above the installed one only when the broker's `/health`
  reports at least that major.minor.0. A broker that is unreachable or reports no version holds the
  update back, with the reason printed; a patch within the installed minor needs no check.

## [0.5.0] — 2026-12-13

### Inbox mod 0.5.0 (increment 5 of `docs/session-mailboxes.md`)

- **The default mode holds one watch.** New `mode` value `auto`, now the default: with the gate open
  (`whoami --json` has a session address and `member_of`) the mod runs
  `agent-msg-bus watch <session address> --member-of <repo address>` and starts no poll timer; with it
  closed (a pin, a broker or relay below 0.5.0) it polls every `intervalSeconds` as before. `poll` and
  `watch` keep their meanings. The 5-minute check read and the 30 s restart are kept.
- **The band shows both mailboxes** in one row, the repo's labelled shared, and a `cursor` frame lowers
  the shared count without a read. Closed gate: the old text.
- **Waking.** Repo-mailbox mail wakes only when its frame carries `wake: true` (D69 (c)); own mail wakes
  as before. `drained` joins the default `wakeKinds` (D72 (a)).
- Mod version 0.4.1 to 0.5.0; the stored band value's shape tag moves to `inbox-2`. Mod tests 107 to 127.

### Address derivation (the 0.5.0 change)

This is the change that makes the next release **0.5.0**: a session's address is derived differently.
It is not released yet (the version in `Cargo.toml` is still 0.4.x), so nothing here takes effect
against a real broker until the release commit moves the version and the broker is upgraded.

- **The relay is in the gate.** A session's `watch` connects through the machine's relay, and a relay
  older than 0.5.0 drops `member_of`. The hook, `whoami`, `read`/`ack` and `watch`'s default
  membership therefore open only when the broker **and** the relay (when it answers) report 0.5.0 or
  later. A relay with no version, or an older one, shuts the gate, and the banner and `whoami` say
  `relay <v> is older than 0.5.0; restart it to use session addresses`.
- **A session that only polls drains too.** A session address registered with its repo's name (the
  hook does) is drainable though it never subscribes. Its clock runs from its last activity of any
  kind (register, `read`, `ack`, a `/sub` opening or closing), kept in wall-clock time in the store;
  a live socket holds it open. A returning registration takes the name back, as a subscription does.
- **`ack --by` defaults to this session's own address** (as `whoami` derives it), so `ack <repo> <id>`
  records the session as the handler of a drained copy. With no session address to derive, the
  address argument is used, as before.
- **Session addresses** (design: `docs/session-mailboxes.md`, increment 3). The SessionStart hook and
  `whoami` derive `<machine>/<repo>.<8 lower-case hex>` from the Claude Code session id, a member of
  the repo address `<machine>/<repo>`, exactly the shape the broker drains. A pin (`pin`,
  `AMB_ADDRESS`) still wins and is not a session address. The old repo-address-first-then-fallback
  logic stays for a repo address only, and a session address has no fallback: two sessions never
  derive the same one. A session id that is not 8 hex digits, an older broker and an unreachable one
  all keep the repo address, as before.
- **Version gate.** Session addresses are used only when the broker's `/health` reports 0.5.0 or later
  (`hook::SESSION_ADDRESS_MIN_BROKER`). Below it, or unanswered, behaviour is exactly today's. The
  relay asks its upstream the same before connecting a subscription with `member_of`, and below the
  gate sends `{"_relay": "upstream_too_old"}` and retries instead of connecting without the repo
  mailbox.
- `register` sends the repo name, which the hook sent empty.
- `watch`'s default membership applies only when the broker does not report itself below the gate, so
  the old fallback name `<repo>.<8 hex>` still connects against an older broker. `whoami` no longer
  offers `migrate` for a live session's address (a live `<repo>.<8 hex>` is not a stranded leftover),
  and offers nothing unless the broker reports itself below the gate.
- `watch <session address>` is a member of its repo mailbox by default (`--no-repo` to opt out).
- `read`, `read --unread` and `--json` of a session address cover the session's mailbox and the
  repo's, oldest first, each message naming its `mailbox`; `total` counts both. `ack` of a session
  address acks each mailbox as far as the id reaches and never moves the shared repo cursor past mail
  not shown; `ack` sends `by` (`--by` to override). `--no-repo` on `read`, `ack` and `watch` reads or
  acks the one mailbox.
- `whoami --json` gains `repo_address`, `session_address` and `member_of`; every field it had is
  unchanged (`tests/json_output.rs` pins the set).
- **One member wakes for repo mail** (D69 (c)). A message to a repo mailbox is still pushed to every
  live member, and the broker marks exactly one member's frame `"wake": true`: the member connected
  longest (the lowest connection id). Other frames carry no `wake` field; a session's own mail, a
  replay and a non-member's frame never do.
- Tests: `tests/token_binding.rs` gains the missing check that a token for one machine cannot join
  another machine's repo mailbox with `member_of` (it passed as written; removing the `bind` of
  `member_of` fails it).

### Added

- **Repo-mailbox membership** (design: `docs/session-mailboxes.md`, increment 1). `/sub` takes
  `member_of=<repo address>`: the socket also reads that mailbox over its one connection. Mail sent
  to the repo address is pushed to every live member, replay on connect carries the session's own
  backlog and then the repo's, and an ack that moves the repo mailbox's cursor sends
  `{"frame": "cursor", "mailbox", "up_to"}` to the other live members. Frames to a member gain
  `mailbox`; a subscriber that sends no `member_of` sees the wire it always did. `/ack` takes an
  optional `by`, the acking session's address, which leaves its own socket out of the cursor frame.
  The membership lives on the connection only; nothing is stored.
- `watch --member-of <addr>`, which passes the parameter, and the relay passes it upstream.
  A broker without membership ignores it; since the 0.5.0 gate (below) the relay itself refuses it
  against a broker under 0.5.0.
- **Drain a gone session's mail into its repo mailbox** (design: `docs/session-mailboxes.md`,
  increment 2). Behind `serve --drain-after [<time>]` (30m with no value), off by default. A session
  address (`<repo>.<8 hex>`) that subscribed with `member_of` and has had no connection for the
  grace has its unread mail re-filed to the repo address as new messages (`drained_from`,
  `original_id`), its cursor moved past them, and its name aliased to the repo mailbox, in one
  transaction. It does not use `migrate`, so the repo cursor never moves back. The disconnect time is
  wall-clock UTC in the store (a new `drainable` table), so a restart keeps it.
- A `/sub` for a drained address takes the name back and stores one `drained` notice from
  `broker/drain`, listing each copy as unread or handled. `/ack` with `by` records `handled_by` and
  `handled_at` on the drained copies it passes. `withdraw`, `send --replaces` and `status` follow an
  original id to its copy. `read` shows `drained from`; `read <addr> --drained` lists every copy.
  `/messages` takes `drained=1`. The new message fields appear only when set.
- Drain follow-ups: mail sent to a drained name stays in the repo mailbox after take-back (unread
  ones are copied then; all are listed in the `drained` notice); a drained copy whose sender is the
  repo address is no longer hidden by the echo filter; a receipt request travels to the copy and
  the receipt names the original id, once.
- `broker/drain` and kind `drained` are refused as a sender and a kind on `/send`, `/replace` and
  `/timer`, as the receipt address and kind are. `/ack` now binds `by` to the token's machine too.

## [0.4.43] — 2026-12-13

### Added

- **Signed senders** (design: `docs/signed-senders.md`). `serve --keys <file>` names a JSON file of
  address to Ed25519 public key (64 hex), read once at start and settable by nothing on the wire.
  A `/send`, `/replace`, `/withdraw` or `/timer` that carries `sig` and `signed_at` is verified: a
  timestamp more than 120 s from the broker's clock is refused, so is a signature already seen in
  the window (in-memory seen-set), and so is one that does not verify or is for an address with no
  key (all 403, naming the reason). A verified message is stored with `signed_by`; a replacement
  never inherits it; a timer carries it to the message it becomes. `read` prints `verified` beside
  the sender and `--json` carries `signed_by` only when set. The encoding that is signed is in
  `docs/usage.md`.
- **`--sign-key <file>`** (env `AMB_SIGN_KEY`) signs `send`, `send --replaces`, `withdraw`, held
  sends, `remind` and `remind --cancel`. **`key new --out <file>`** writes a private key (never overwriting) and prints
  the public key; **`key public <file>`** prints it again.
- `messages.signed_by` and `timers.signed_by` columns, added in place to an existing database.
- **Unsigned mail from a keyed address is refused (D53 (a), 13 Dec 2026).** A request with no
  signature whose sender address has a key in `--keys` is a 403 naming the fix (pass `--sign-key`
  or set `AMB_SIGN_KEY`) on `/send`, `/replace`, `/withdraw`, `/timer` and `/timer/cancel`; nothing
  is stored. Addresses with no key are unaffected. `/timer/cancel` now carries a signature too
  (route `timer/cancel`, `from` = `addr`, `target` = the timer id), and `remind --cancel` signs
  with `--sign-key` / `AMB_SIGN_KEY`. A broker with keyed addresses needs every client of those
  addresses signing before it is started with them.
  The decision is one function in `src/server.rs`, `unsigned_for_keyed_address`.
- Dependencies: `ed25519-dalek` 2 and `getrandom` 0.3.

### Fixed

- **Many writers on one database file were slower and could fail with "database is locked" on
  Windows after the SQLite upgrade above.** The bundled SQLite is now built with
  `SQLITE_ENABLE_SETLK_TIMEOUT=1` (`.cargo/config.toml`), so its Windows file layer waits for a
  contended lock in the operating system, up to `busy_timeout`, instead of sleeping and retrying.
  Measured on the 100-writer unit test on Windows: median 2.6 s down to 0.4 s. On Linux the option
  is compiled in too, but this SQLite's Unix file layer has no blocking lock and keeps polling;
  the same test took 0.09 to 0.23 s with and without it.

### Security

- Dependencies raised past their advisories (`Cargo.lock` only): `serde_json` 1.0.151 to 1.0.157
  (RUSTSEC-2026-0649, RUSTSEC-2026-0650, RUSTSEC-2026-0659), `url` 2.5.8 to 2.5.9
  (RUSTSEC-2026-0592), `webpki-roots` 1.0.9 to 1.0.12 (RUSTSEC-2026-0381).
- `rusqlite` 0.32 to 0.44, which takes `libsqlite3-sys` 0.30.1 to 0.41.0 (RUSTSEC-2026-0459) and
  the bundled SQLite from 3.46 to 3.55.0. No source change was needed. An existing database file
  opens and reads unchanged, checked by writing one with the previous build (messages and a held
  timer) and reading and sending on it with this one.
- `tokio` 1.53.1 to 1.54.2 (`Cargo.lock` only), past the unsound-warning RUSTSEC-2026-0386
  (`AsyncFd::new` and related constructors).
- `ed25519-dalek` 2 to 3, which takes `curve25519-dalek` 4.1.3 to 5.1.0 (RUSTSEC-2026-0620, a bug
  in its AVX-512 backend, which only a nightly build compiles). Keys and signatures are byte for
  byte the same: a test pins RFC 8032's first vector and a signature made by the 2.2 build.

## [0.4.42] — 2026-12-10

### Added

- **`withdraw <id> --from <addr>`** takes back a message its recipient has not acked. Only its
  sender can, under the same token binding as `send`; refused 409 once the recipient's mailbox
  cursor (resolved through migrations) has reached it, 404 for an id nothing holds, 400 for a timer
  id. The row is kept with a `withdrawn_at` time and is skipped by `pending_for`, `/messages
  ?unread=1`, `/peers` counts, `/pending` (which `/pending/sub` catches up from) and the replay on subscribe; `read`
  without `--unread` shows it marked `WITHDRAWN`. Withdrawing twice is the same as once.
- **`send --replaces <id>`** (route `POST /replace`, its own route so an older broker answers 404
  instead of delivering a second message): withdraws the old message and stores the new one, with a
  new id and `replaces` set, in one transaction. Same recipient and same sender required, refused
  once acked or already withdrawn. `read` prints `replaces <id>`; the JSON carries `replaces`.
- **`status <id> --from <addr> [--json]`** (`GET /status`): `unread`, `acked`, `withdrawn` or
  `replaced`, with `replaced_by`. Sender only.
- **`send --receipt`**: when an ack first passes a flagged message, the broker sends its sender one
  message of kind `receipt` from `broker/receipt`, in the same transaction as the ack. Exactly once
  per message, none for a withdrawn one. Every send route refuses `broker/receipt` as the sender
  and `receipt` as the kind, in every binding mode.
- **Inbox mod 0.4.1:** a `receipt` wakes no session, even one listing it in `wakeKinds`, and is left
  out of the unread band and its count.
- The `messages` table gains `withdrawn_at`, `replaces`, `receipt` and `receipted_at`, added in place
  on an existing database (guarded by `pragma_table_info`). A message's JSON gains `withdrawn_at` and
  `replaces` only when set, so what a client reads today is unchanged.

## [0.4.41] — 2026-12-03

### Added

- **The inbox mod wakes a warm session for any unread mail** (mod 0.4.0). New option
  `wakeAllWithinMinutes` (default 50, 0 = off): while the session's last turn ended less than that
  many minutes ago, unread mail of any kind, `fyi` included, starts a turn. A session idle longer,
  or with no turn finished yet, is woken only for `wakeKinds`, as before. This follows the mod-ux
  repo's `docs/turn-starts.md`, "When a mod may start a turn": an `fyi`-only wake at most once per
  10 minutes per session (an `fyi` inside the 10 minutes waits and goes out with the next wake, with
  a timer for the end of the 10 minutes), an `fyi` whose subject starts with "Re" (`/^re\b/i`) never
  wakes, every message wakes once across reloads, and never in a non-interactive run. Each warm
  wake appends a JSON line to `warm-wakes.jsonl` (format and path in the mod's README).

### Changed

- **The inbox mod's wake is a pointer only** (mod 0.4.0): counts and kinds, the address, and the
  `read` and `ack` commands (ack of the last id). It no longer carries the id list, the sender or
  the subject, which are third-party text. The tests that asserted them were changed to the new text.

## [0.4.40] — 2026-11-19

### Fixed

- **The inbox mod's wake names the binary it runs, not a bare `agent-msg-bus`** (mod 0.3.2). The
  read and ack a wake gives, and the band's "read it whole" line, said `agent-msg-bus read ...`,
  which fails where the binary's folder is not on PATH: seen 19 Nov 2026 on a second machine,
  exit 127 in Git Bash and "not recognized" in PowerShell. They now name the path the mod itself
  runs (its `binary` option, else `%LOCALAPPDATA%\agent-msg-bus\agent-msg-bus.exe`), with forward
  slashes so both shells take it unquoted, and single-quoted if it holds any other character.

## [0.4.39] — 2026-11-18

### Changed

- **The SessionStart text names `remind` and `job`**, with the session's own address filled in:
  how to wake itself later (`--in`, `--at`, `--list`, `--cancel`), what a due reminder does to a
  live, idle session (the inbox mod wakes it) and to one that has ended (it waits, and the next
  session on the address is told at start), and how to be told when a command ends (`job run`,
  `job watch`). On 17 Nov 2026 a session set a `CronCreate` for a morning task, which dies with
  the session, because nothing it loaded named `remind` (asked by a weekly review, on the user's
  decision).

## [0.4.38] — 2026-11-17

### Fixed

- **The inbox mod no longer wakes a session for mail its own turn already handled** (mod 0.3.1).
  A wake is a prompt, and a prompt submitted mid-turn runs only once the session is idle. So mail
  found during a turn woke the session after that turn, even when the turn had read and acked
  it. Seen 17 Nov 2026: a timer found mid-turn woke its session about ten minutes later, for a
  message acked six minutes before. The mod now follows the main loop's turns (`turn.start`,
  `turn.complete`; a subagent's turn holds nothing), marks and sends nothing while one runs, and
  reads again when it ends, however it ends, waking only for what is still unread.

## [0.4.37] — 2026-11-17

### Added

- **`job run`: a command that reports to a session when it ends** (Phase 11 piece D in
  `docs/plan.md`). `agent-msg-bus job run --to <addr> -- <command>` runs the command and sends one
  message of kind `job` when it ends, with the exit code or signal, the run time and the last 20
  lines of output, and exits with the command's own code. `--match <regex> --every <interval>`
  also reports matching lines: the first at once, later ones at most once per interval, and any
  still held with the end. The interval has no default, by the user's decision (15 Nov 2026). It
  sends from `<machine>/job` and refuses a `--to` equal to its sender, since the broker never
  delivers a sender its own mail. The end message is retried for 15 minutes through a broker
  restart, then printed to stderr with exit code 75. Client-only: no broker change. New
  dependency: `regex-lite`.
- **Timers: a message held until a time, and `remind`** (Phase 11 piece C; broker change).
  `send --at <time>` or `--in <interval>` holds any message; `remind <addr> --at|--in --subject …`
  is a message of kind `timer` to the address itself, the one kind a sender is delivered. The
  broker keeps held messages in a table of their own and mints the message, with its id, when it
  comes due, so acking later mail cannot ack a timer away; it fires once a second against the wall
  clock, and on start for timers that came due while it was down. New routes `POST /timer`,
  `GET /timers` and `POST /timer/cancel`; an older broker answers 404 and the client names the
  version needed. `remind --list` and `remind --cancel <id>`; `ack` refuses a timer id and names
  the cancel. Setting and cancelling follow token binding. A held timer counts as traffic for the
  sweeper.
- **`job watch`, for a job that is already running.** `--pid <pid>` reports when the process
  ends, with its exit code on Windows (Linux tells only the parent, and the message says so);
  `--file <log> --match <regex> --every <interval>` reports lines added to a file after the watch
  starts, following truncation and replacement. Pid reuse is guarded: a handle on Windows, the
  process start time from `/proc` on Linux.

## [0.4.36] — 2026-11-15

### Changed

- **`/pending` and `/pending/sub` follow token binding when they name another machine.** A
  token asking for another machine's waiting mail, with `machine=`, gets a `binding_warning` in
  warn mode (the feed's warning goes to the broker's log, as for `/sub`) and a 403 in enforce mode.
  Its own machine, the default, is never warned about. Reading a mailbox stays unbound, as before:
  this covers only the routes that list a whole machine. Decided by the user before turning
  enforce on.

## [0.4.35] — 2026-11-15

### Added

- **The inbox mod wakes its session for mail that needs it** (mod 0.3.0, Phase 11 piece A in
  `docs/plan.md`). A new message of a waking kind, `request`, `blocking`, `timer` or `job` by
  default (the `wakeKinds` option), starts one turn with a pointer: id, sender, kind, subject and
  the `read` and `ack` commands, never the body, framed as the plugin's message. The ids woken for
  are kept in the plugin's store, shared by the machine's sessions and keyed by inbox, so a reload,
  a restart or a second session on one inbox does not wake for a message twice. When more is
  waiting than the band lists, the wake reads up to 200, so new mail behind a backlog still wakes.
  A `-p` run or an SDK host is never woken. This reverses the "show only" decision of 14 Oct 2026,
  at the user's request.
- **`peers --pending --json`, over a new read-only `GET /pending` route** (broker and client), for
  a launcher that starts ended sessions whose mail needs them (Phase 11 piece B). It lists one
  machine's addresses (by default the machine the token is for; `--machine` for another) with
  unread mail of the waking kinds (`--kinds` to change them): the session id, `cwd` and
  `registered_at` last registered, the count, the kinds, the oldest `ts`, the newest id, and
  whether a socket is live now. `session_id` is null for an address no session registered. Asking
  moves no cursor and writes nothing. An older broker answers 404, which the client reports as the
  version needed.
- **`watch --pending`, over a new WebSocket route `GET /pending/sub`**: the same question as a live
  feed, for a launcher that stays connected. One JSON line per new message of the waking kinds and
  registered address it reached on the machine, `{address, id, kind, ts}`, never a subject or a
  body; a message sent to a pattern gives a line per matching address, and none for its sender.
  Holding the feed claims no address, consumes nothing and makes no address look live. Nothing is
  replayed: a `connected` line on each connect says when to catch up with `peers --pending`. It
  reconnects with backoff, and stops at once on a 404 (a broker older than 0.4.35) or a 401.

## [0.4.34] — 2026-11-15

### Changed

- **The inbox mod's count is a row above the prompt that opens on a click** (mod 0.2.0). The
  status line takes no clicks, so the count moved to the band: `bus: N unread for <addr> · show`.
  A click lists up to 20 unread headers (age, sender, kind, subject); a click on a header opens
  that message's body under it, up to 20,000 characters, control characters removed. Opening reads
  and acks nothing, and nothing reaches the model. The status line keeps `bus: unreachable` and the
  watch notices. Bodies too large for one read still give the count. `tests/json_output.rs` now
  pins `ts` and `body` in `read --unread --json`, which the mod reads.

## [0.4.33] — 2026-11-13

### Added

- **A token can be bound to its own machine's addresses.** No route compared the address a request
  acts for with the machine its token is keyed under, so any machine's token could send under another
  session's name, ack its mailbox empty, register, migrate or forget it, or subscribe to its live
  mail. `serve --token-binding warn|enforce` closes that. `warn`, the default, refuses nothing: the
  reply carries `binding_warning`, the client prints it, and the broker logs it. `enforce` refuses
  with a 403 naming both machines. Sending to another machine, and every read, stay unbound. See
  *Each token acts for its own machine* in `docs/operations.md`.

## [0.4.32] — 2026-11-08

### Added

- **`AMB_ADDRESS` gives a started session its own mailbox.** Whatever launches a session can set it,
  and the SessionStart hook pins the session to that address before registering, so it never touches
  the repo address. A name the bus refuses is reported at the top of the banner, and the session
  starts as before. Opt-in, so no existing session's address changes. See *Sessions started by
  another session* in `docs/usage.md`.

### Fixed

- **`whoami` no longer tells you to `migrate` a role into the repo address.** Any `<address>.<suffix>`
  was reported as an abandoned session name, so a deliberately pinned role drew a command that would
  have folded its live mailbox into the shared one. Only the 8-hex and `nosession` suffixes that a
  fallback mints are reported now, and a shared last word no longer reads as the same session.
- **`pin` refuses a wildcard.**

### Documentation

- `docs/usage.md` said two live sessions in one repo cannot share a mailbox. That holds only for
  subscribed sessions: without a socket there is no 409, and they share one cursor.

## [0.4.31] — 2026-11-04

### Security

- **rustls 0.23.46, for three advisories that cover every version below it:**
  GHSA-c8m5-c952-6cm4 (medium; `Debug` formatting of a session exposes TLS master secrets and
  resumption PSKs), GHSA-w44r-93j7-qv28 (low; an unauthenticated ServerHello poisons the per-name
  key-exchange record, so later ClientHellos carry only a classical X25519 share) and
  GHSA-h2v8-394m-p7vv (low; Brotli certificate decompression). The Brotli code is not compiled in
  here, as no dependency enables that feature. TLS is used only by the CLI and the relay, so
  updating the clients is enough; the broker needs no upgrade for this.

## [0.4.30] — 2026-10-21

### Security

- **rustls 0.23.45, for GHSA-2mjx-qc3c-rqvc** ("TLS 1.3 handshake messages incorrectly accepted
  across encryption level boundaries", moderate; versions 0.23.13 to 0.23.44 are affected). The
  lockfile held 0.23.43. rustls-webpki moves with it, from 0.103.13 to 0.103.16. TLS is used only
  by the CLI and the relay, when they reach a broker over `https://` or `wss://`; the broker serves
  plain HTTP and builds no TLS config, so updating the clients is enough.

## [0.4.29] — 2026-10-21

### Fixed

- **A message id is never minted below one already stored.** An id starts with the broker's clock,
  and a cursor means "everything above this id". So a clock stepped back, by a time-sync
  correction or a restart into an earlier time, could mint an id below one a reader had acked, and
  that message was never unread for that reader, with nothing to report it. Now a new id is above
  the newest stored one: behind it, the id keeps that id's time and counts on from its counter.
  `ts` stays the real time of sending. The newest id is read from the table on each send, so this
  holds across a restart. **A broker change: deploy the broker for it to take effect.**

- **`update` no longer lists itself as a process still running the old build.** It exits right
  after its report, and listing it beside the relay made every update look as if two processes
  needed a restart. `self-update` uses the same list.

- **The mod rereads the inbox only after a command that runs the bus CLI.** It reread after any
  command that named `agent-msg-bus` anywhere and had a word like `read` or `send` in it, which is
  every command run inside this repository's folder with such a word. Now the subcommand has to be
  the word straight after the binary's name or path, or after a shell variable holding that path.
  A wasted read cost about 0.1 s and no model turn, so this is tidiness rather than a cost fix. The
  mod is now 0.1.1.

### Changed

- **The mod's README records that it works in the desktop app too**, as reported by the user, so
  the API's "CLI only" mark on `$.process` does not exclude a session the desktop app runs on the
  same machine. Remote Control is still unchecked.

## [0.4.28] — 2026-10-15

### Fixed

- **The session-start banner no longer tells a session to update a client that is already the
  newest build.** Any difference between this client and the broker or relay produced
  `⚠ BUILD MISMATCH` and the `update` command. After a client-only release that is backwards: the
  broker and relay are older on purpose, and `update` has nothing to install. After 0.4.27 every
  session on the machine got that advice at every start. Now the direction decides:
  - A build newer than this client keeps the warning and the `update` command.
  - So does a version that is not three numbers, which cannot be put in order.
  - A build older than this client gets a short note that this session has nothing to do. An
    older broker is upgraded on its own host. An older relay runs the installed build once it is
    restarted, and the note says to check its supervisor first.

  Versions are compared as numbers, so 0.4.10 is newer than 0.4.9.

### Changed

- **The mod's README gives the install that was tested**: a git URL with the release tag after
  `#`. `@` is how `marketplace list` shows the pin, but in the add command it fails the clone. It
  also says the mod has run in a live terminal session, how Claude Code draws its status line, and
  that a trial needs a second sender address, because the broker never delivers a sender its own
  mail.

## [0.4.27] — 2026-10-14

### Added

- **`scripts/swap-broker.sh` upgrades a running broker and keeps a way back.** It runs on the
  broker's host and works through these steps:
  - checks the build's sha256, and that it runs on this host, which is also the glibc check;
  - stops the service and cold-copies all three database files, hash-checking each copy;
  - renames the old binary aside, puts the new one in place and starts the service;
  - accepts the swap only when `/health` reports the new version.

  Otherwise it puts the old binary back, clears the unit's start limit and starts it. It never
  restores the database by itself. When the old build does not come back either, it prints the
  restore command, which removes the WAL first. Its tests run under `cargo test` on Linux, with fake
  builds and a fake `systemctl`. One case swaps the real broker binary, because only the real broker
  shows whether the script's `/health` probe gets a reply it can read.
  It is the procedure that upgraded a real broker to 0.4.26, rewritten to name no deployment.
  `docs/operations.md` section 7 describes it.

- **`docs/operations.md` says to check a private root before naming it in `ca_file`.** A root
  downloaded over plain HTTP can be swapped on the way, and the token then goes to whoever holds the
  swapped root. Compare its SHA-256 fingerprint with one read on the host that holds the root. The
  first rollout of 0.4.26 skipped this step, and the receiving machine's session caught it.

- **`claude-code-mod/`, a Claude Code mod that shows a session's waiting mail.** The count goes to
  the status line, with a toast when it rises, and no model turn starts. It finds the inbox with
  `whoami --json`, and reads it with `read --unread --json` once a minute and right after the
  session runs the bus CLI. A `watch` mode is available, off by default because it subscribes
  the address. It never acks, never shows a body, and never puts mail where the model reads it.
  The repository root is now a marketplace that lists it. A prototype: 26 tests under
  `claude plugin test`, and 19 seeded defects, all caught. It has not yet been seen working in a
  live session.

- **JSON output for a program watching a session's inbox.** `read <addr> --unread --json` prints
  `{addr, total, messages}`; `total` counts everything waiting, so `--limit 0` is a count alone.
  `whoami --json` prints the address, the pin, the fallback, the name bound on the relay, and
  `inbox`, the one to read mail from. `registered` is `null`, not `false`, when the broker could not
  be asked. Both are formatting in the client; the broker is unchanged. Written for a status-line
  notifier, so it parses no text meant for a person.

### Fixed

- **`read --unread --limit 0` no longer says "nothing unread" while mail is waiting.** It printed
  that whenever nothing was shown, and `--limit 0` shows nothing. It now gives the count.

- **`sub-url` no longer prints the token in a URL for an https broker.** It used to print a plain
  `ws://` URL with the token in its query whatever the broker's scheme. That URL could not connect
  to a TLS port. Had anyone used it, the token would have landed in the TLS front's access log,
  the leak 0.4.26 removed from the relay. For an `https://` broker it now exits 1 and points at
  `watch`, which goes through the relay with the token in a header. Plain-http brokers get the same
  URL as before. A peer found this on 0.4.26 by reading the code.

## [0.4.26] — 2026-10-11

### Added

- **A machine can reach the broker through a TLS front.** This is for a laptop that is away from the
  broker's network and comes in through a reverse proxy that terminates TLS. Before this, the relay
  always built a `ws://` URL, and the WebSocket client had no TLS at all, so an `https://` broker
  could not be reached on the relay leg.
  - The relay now connects to an `https://` broker over `wss://`. The CLI and the hook already spoke
    `https://`, and now share the relay's trust settings.
  - **`ca_file`** (config key; `--ca-file` / `AMB_CA_FILE` override it) names a PEM file of
    private roots to trust alongside the public web roots. Both legs use it. The operating system's
    certificate store is not consulted.
  - A `ca_file` that cannot be read, or holds no certificate, is an error at once that names the
    file: the relay will not start, a CLI command exits 1, and the hook says so in the banner.
    Trusting nothing extra while looking configured is the failure this avoids.
  - An untrusted certificate is reported with the setting that fixes it, not as a bare
    `UnknownIssuer`. The hint reaches the session through the relay's status frame.
- **The broker's `/sub` accepts the token in an `Authorization: Bearer` header**, as every other
  route already did. Before this it read only `?token=`, so subscribing meant writing the token into
  any proxy access log on the way.

### Changed

- **The relay sends its token as `Authorization: Bearer` on every upstream connect.** For an
  `https://` broker it sends it **only** there, and the URL carries no token. For a plain `http://`
  broker it sends the query token as well, because older brokers need it.
- **Deploy order: broker first.** A broker older than 0.4.26 refuses a relay pointed at an
  `https://` URL with 401. A relay on `http://` is unaffected, so this release can reach clients in
  any order until a machine's `url` changes to `https://`.

## [0.4.25] — 2026-10-07

### Fixed

- **`update` no longer piles every replaced build up beside the live binary.** It renamed the
  installed binary aside as `<name>.<version>.old` in the same folder and never removed one. On
  7 Oct one machine had 23 of them, 0.4.0 through 0.4.23 plus one `.unknown.old`, 162 MB in all.
  Reported from that machine.
  - Replaced builds now go into an `old/` folder beside the binary.
  - After every swap, `update` and `self-update` keep the three newest builds and remove the rest.
    Versions are compared as numbers, so 0.4.10 counts as newer than 0.4.9, and a label that is not
    a version counts as oldest.
  - Loose builds left by earlier releases are gathered into the folder first.
  - A build some process is still running cannot be deleted on Windows. It is left in place,
    reported, and tried again next time.
  - Nothing except `<name>.*.old` files is touched.
  - **`update` tidies even when it finds nothing newer to install,** so a machine can clean up
    without waiting for a release. `--dry-run` reports what it would move and remove.

 — 2026-10-07

### Fixed

- **The SessionStart hook no longer hangs on a broker that accepts the connection and never
  answers.** None of its three broker calls had a deadline; only the relay check did. A stalled
  broker therefore held the hook until Claude Code killed it at the hook's 15 s limit, and the
  session started with no banner at all. Reported from a machine that recorded two such
  timeouts, both during mass restarts.
  - **Before:** measured against a listener that accepts and stays silent, the 0.4.23 hook was
    still waiting when a 20 s cap killed it, and had printed nothing.
  - **Now:** every client call has a deadline. CLI commands get 30 s, and each of the hook's
    broker calls gets 3 s, so the worst case is 2 s + 3 x 3 s = 11 s. A compile-time assertion
    keeps that inside the 15 s limit, with 2 s spare.
  - **Unconfirmed, not failed:** the same stalled broker now gets a banner in about 6 s.
    `ClientError::Timeout` is a separate error, because a register that timed out may still have
    landed. So the banner says the registration is UNCONFIRMED and points to `whoami`, rather than
    claiming the session is not registered.
- **`docs/usage.md` no longer warns about a sweeper bug fixed in v0.2.0.** It said a single
  broadcast to `machine/*` made every address on that machine unsweepable. That stopped being true
  when being addressed by a wildcard came to count as delivery rather than participation. The
  warning now says what a broadcast still does: it reaches every matching address, including
  abandoned ones, and stays unread in each until acked.

### Added

- **The banner ends with a one-line timing of the hook's own steps**, for example `hook timing
  (in-process, ms): relay 2, broker 1, register 0, peers 24, total 29`.
  - Claude Code records its own `durationMs` for the hook in the same transcript, so the difference
    between the two is the time spent outside this binary.
  - Measured on 7 Oct, that is most of it. The whole hook runs in about 0.13 s wall-clock and
    25-58 ms in-process, against a recorded median of 3.4 s.
  - The line lets that be attributed run by run before anything is optimised.

## [0.4.23] — 2026-10-01

### Added

- **`read --unread` lists exactly what is waiting.** Under the polling model `read` is how a
  session gets its mail, but plain `read` is the stored log, so there was no way to see only the
  unread mail. `--unread` asks the broker for what the cursor says is pending: oldest first, and
  never your own sends.
  - **Oldest first is deliberate.** An ack covers everything up to its id, so a newest-first page
    would let a session ack past mail it never saw. When more is waiting than `--limit` shows, the
    output says so and gives the ack command for the last id shown.
  - **Broker side:** `/messages?unread=1` answers with `"unread": true` and the total. A broker
    older than 0.4.23 ignores the parameter and returns the log. The client refuses that reply,
    exits non-zero and says why, instead of printing the log as unread. Verified against a live
    0.4.15 broker.
  - **Refusals:** an address nothing answers to gets a 404, because it has no cursor and every
    message it ever matched would come back as unread. `--unread` with `--since` is refused too.
  - **Banner:** the SessionStart banner hands sessions `read --unread` when the broker is 0.4.23
    or later, and the plain form with its caveat otherwise.

  This is an additive parameter and field, so it is a patch release: old clients and old brokers
  keep working with the new ones.

### Fixed

- **The banner and the docs no longer present `read` as the inbox.** `read` prints an address's
  stored log: sent and received, acked or not. The 0.4.18 banner told every session to read its mail
  with it, and `docs/usage.md` described it as *"what is waiting"*. So a session that acked, then
  re-read to check, saw the same mail and concluded the ack had failed. That was reported on
  1 Oct.
  - The banner, `read --help` and the usage doc now say it is a log.
  - They point to `peers` for the unread count, and to `--since <the id you last acked>` to list
    only what is new.
- **`migrate` says what "inherits its unread mail" costs.** The merged mailbox has one cursor, the
  older of the two, so a migration can never skip mail. In exchange, mail the old name had already
  acked past that point counts as pending again. One migration on 1 Oct took a mailbox from 0 to 8
  pending, which read like a bug. Its help and output now say so, and that nothing was lost.

## [0.4.22] — 2026-10-01

### Fixed

- **A session's address no longer disappears from the broker about six hours after it starts.**
  The SessionStart banner said *"registered with the broker"*, and it was true when printed. Hours
  later `whoami` said **NOT REGISTERED**. Two sessions reported this on the same day. The cause:
  - `register` stored the address as *provisional*, and only a subscription promoted it.
  - Since 0.4.18 sessions poll instead of subscribing, so nothing ever promoted it.
  - The broker's sweeper expires provisional rows that have no traffic after `--provisional-hours`
    (default 6).

  So every quiet repo mailbox was forgotten. Mail sent to it afterwards was stored with a warning
  and no owner. When the session registered again, it got a fresh cursor at the head, so that mail
  was never counted as unread. Addresses that had subscribed before 0.4.18 were promoted back then,
  which is why the defect only showed on newer ones.

  **Registering is now joining:**
  - `register` writes a joined row, and promotes an existing provisional row on conflict, so the
    next session start repairs what an older broker wrote.
  - It still never demotes.
  - The sweeper and the age-based prune are unchanged. They now apply only to rows nothing has
    registered.

  The fix is in the broker, so it takes effect when the broker runs this build. The client
  version does not matter.
- **`docs/plan.md`'s commit references resolve again.** Six ids in the phase table and the
  relay-supervision notes had stopped resolving in an earlier history change, before the 25 Sep
  rewrite. Each is now the commit that actually did the work, identified by what it contains, not
  by a matching subject. The scaffold commit is the one that added `.gitattributes`. The store
  commit adds the three tables and exactly the 12 tests the table cites. The broker commit adds the
  routes, `/sub` replay and token auth. The relay and hook commits each add their file. For the
  supervision fix the evidence is doubled: its diff carries the `Run(..., 0, True)` + `WScript.Quit
  rc` change the notes describe, and a later commit's message names it.
- **The repo's first public CI run was red, on a lint the development machine could not see.**
  clippy's `result_large_err` rejected `watch::bind` returning the large `tungstenite::Error` by
  value. CI's `stable` was rustc 1.98.1 and the development machine's was 1.95.0, whose clippy does
  not have that lint, so every local check was clean. The error is now boxed. It is only built when
  a connect fails, so the allocation costs nothing that matters, and `?` converts into the box on
  its own. Reproduced locally on 1.98.1 before the fix, clean after it.

### Added

- **`rust-toolchain.toml` pins rustc 1.98.1, with clippy and rustfmt.** Local builds, CI and the
  release workflow now run the same compiler and the same clippy. CI and release install it with a
  bare `rustup toolchain install`, which reads the pin, instead of naming `stable`, which is what let
  the two drift apart. A newer toolchain is now a deliberate one-line commit, with its new lints
  fixed in the same change, instead of a red badge caused by nobody's change.

### Changed

- **`peers` now lists every registered address, not only those that have subscribed.** This
  follows from the fix: a registration is a claim on a mailbox, so the roster shows it. `peers
  --all` adds only provisional rows, which a current broker writes only for a subscription with no
  registration (promoted at once) and which older brokers left behind.
- **CI and release run `actions/checkout@v7` and `actions/cache@v6`**, up from `@v4`, which GitHub
  flagged as targeting the deprecated Node 20 runtime. Both new majors run on Node 24. Their
  breaking changes were read, not assumed, and none touches these workflows. checkout v6 moved
  persisted credentials into a separate file, and nothing here relies on them. checkout v7 blocks
  fork-PR checkout under `pull_request_target` and `workflow_run`, and these workflows use neither.
  cache v5 needs runner 2.327.1, which GitHub-hosted runners exceed. cache v6 is an internal ESM
  migration, and the `path`, `key` and `restore-keys` inputs used here are unchanged. This is its
  own commit, so a red run has one suspect.
- **The design doc and the scripts no longer describe one particular lab.** A full-history
  publication audit on 25 Sep found what the 18 Sep pass had missed in the current files: container
  ids written in lower case, which a case-sensitive scan never matched, a
  service-user name, the firewall's make and model, and pointers into the lab's private repository.
  Each is now the role it stood for — the broker host, the lab's firewall — and the pointers are
  gone, because a reader of this repo cannot follow them.
- **Example LAN addresses are named placeholders (`<broker-ip>`, `<proxy-ip>`, …), not numbers.**
  The audit asked for the RFC 5737 documentation range instead of `10.0.0.x`, and was right that a
  private-range number cannot be told apart from a real one. But several of these addresses sit
  inside quoted refusals whose whole point is that the address *is private*, and `192.0.2.x` is not
  — so a documentation-range number would have made those quotes false. A name is neither real nor
  wrong. Placeholders appear only inside code, because in Markdown prose `<broker-ip>` is read as an
  HTML tag and vanishes when rendered.
- **`scripts/bootstrap-client.ps1` now requires `-BrokerUrl`.** It defaulted to an example address,
  which could never be right on another network and would fail later, less clearly than a missing
  argument. The usage examples show one.
- `docs/plan.md` stays in this repo as the design and decision record, with every deployment detail
  stated by role; the lab's own inventory lives in the lab's repository.

## [0.4.21] — 2026-09-23

### Fixed

- **`subscription_dead`'s "two consecutive checks" did not hold across a resume — the one case it was
  built for.** The heartbeat timer used tokio's default missed-tick behaviour, `Burst`, and on this
  platform `Instant` keeps advancing while the machine is suspended (measured: the 0.4.15 relay
  defect). So after a 2h54m sleep the timer owed ~34 ticks and fired them at once on waking; two of
  them counted as "two consecutive checks" seconds apart, and the alarm fired about a minute after
  resume. Reported from the field on 20 Sep by the session on the one machine that sleeps, which
  asked exactly the right question — two checks, or two catch-up ticks? — and could not answer it
  because the frames carried no time. The code answers it: catch-up ticks. That death was real, so
  the alarm told the truth; the risk was the false positive 0.4.12 removed, a resume transient seen
  twice within seconds.
- The timer now uses `Delay`: the overdue check fires once, and the next is a full five minutes
  later. Pinned by a paused-clock test that jumps three hours and asserts the confirming check waits
  the full interval — it failed against the old timer, which is the reproduction.
- The relay's 15-second watchdog has the same default and was checked and left alone: a burst there
  only repeats a staleness test, and the first stale answer breaks out of the loop and drops the
  timer, so it can act at most once. The broker's intervals run on a host that does not sleep and
  are untouched, which keeps this release client-only.

### Added

- **Every `_watch` frame carries `at`, the UTC time the watch wrote it**, and the
  `subscription_dead` alarm names both checks — when the run of not-live answers began and when it
  was confirmed. The frames were timeless, so the only time anyone could put on an alarm was when a
  session happened to read it, and the question above took two days of inference instead of a
  glance at the stream.

## [0.4.20] — 2026-09-18

### Fixed

- **`self-update`'s implicit fallback to this repo's `target/release` build is gone.** It lasted one
  day and was worse than having no fallback: `default_source_path` is *relative*, so it resolved only
  when the command happened to be running inside the repo. From a repo shell `self-update` installed
  the local build; from a startup task — the entire reason the command exists — the same command
  silently found nothing and reported "no source configured". One command, two behaviours, decided by
  the working directory. Found by the session that wired it into a real starter, within a day of it
  shipping, because it ran the command from where it would actually run rather than from the repo.
- Making the path absolute would have fixed the inconsistency and kept the real hazard: a logon would
  then install whatever that machine last happened to compile, which is the shape of the near-
  downgrade on 16 Sep. **An unattended updater takes an explicit source or does nothing**, so
  `self-update` now resolves `--from`, `AMB_UPDATE_SOURCE` and `update_source` and stops there,
  saying what to set when it finds none. `update` is unchanged and still defaults to the repo build —
  a person types that one standing in the repo.

## [0.4.19] — 2026-09-18

### Added

- **`self-update`: one fixed line for a machine's startup script, so the script never needs changing
  again.** Every decision about whether to update lives in the binary, not in the launcher: the
  launcher calls `agent-msg-bus self-update` once per boot and the binary works out whether there is
  anything to do. The source is the first of `--from`, `AMB_UPDATE_SOURCE`, `update_source` in the
  config file, then this repo's `target/release` build if there is one — explicit beats ambient, and
  the repo build is last because it is the one that goes stale by accident. A machine with none of
  those configured never self-updates, which is the safe default for one nobody has told where
  builds come from.
- **It always exits 0**, including when the swap itself fails, because the caller is a boot task with
  a fleet to start: a machine left on yesterday's build is a far smaller problem than a fleet that
  did not come up because an update check went wrong. Failures are printed to stderr rather than
  swallowed. Nothing is killed or restarted, exactly as `update`.
- An older source is refused here too, and that matters more unattended than it does by hand: a
  stale source would otherwise reinstall itself at every boot. A version that cannot be compared
  installs nothing and says so, rather than being turned into a verdict.
- `update_source` is a new optional config key. Absent means unset, and old config files keep
  working unchanged.

### Changed

- **Example addresses no longer carry real machine names.** Two of them appeared 43 times across the
  docs, the changelog, doc comments and test data, as the machine half of example bus addresses. They
  are now the `machine-a` / `machine-b` placeholders the rest of the documentation already used, so
  the convention is consistent and the repo carries no real host names. No behaviour change: every
  occurrence was prose or test data, and the addressing format is untouched. Raised by a sweep of the
  repositories planned for release.
- **Container ids are gone from the design doc and one source comment**, 18 of them, replaced by the
  role each was standing for: the broker host, the Linux server, the Gitea host, the MQTT container,
  the reverse proxy. An id identifies this particular installation and means nothing to a reader
  without its inventory; the role is what the sentence was always about. Products stay named — the
  reverse proxy and the hypervisor are named the same way the sessions this bus serves are.
- **`docs/plan.md` now says outright that its addresses and host names are illustrative** — and why
  they are deliberately private-range rather than RFC 5737 documentation addresses: the client-side
  guard being demonstrated refuses an address *for being private*, so a documentation-range example
  would make the quoted refusals nonsense. The same sweep asked whether one of them was a live
  address; it is not, and now the page says so rather than leaving a reader to work it out.

## [0.4.18] — 2026-09-17

### Changed

- **The SessionStart banner no longer tells a session to arm a subscription, and no longer hands it
  a call to paste.** It had done both since the beginning, and 0.4.16 made it worse by adding
  "re-arm on every expiry notice" — which is exactly the recurring cost the standing decision of
  15 Sep 2026 exists to stop: Monitor expires a watch after 30 minutes even with `persistent: true`,
  and each expiry notice starts a paid turn, about 48 a day per subscribed session whether or not
  any mail arrives. A banner carrying a paste-ready `Monitor({…})` call silently reinstated that on
  every new session, whatever anyone had decided. The banner now states that the session is not
  subscribed and why, in the session's own context where the decision actually gets made.
- **The banner says how much mail is waiting.** With nothing subscribed, reading *is* the delivery
  mechanism, so a session needs to know at start whether to look. The count comes from the existing
  `/peers` route — no broker change — and a failure to fetch it is reported as "could not be asked"
  rather than shown as an empty mailbox, because a session that reads "nothing waiting" stops
  looking.
- **Push is still supported, now as a deliberate choice**: the `watch` command stays in the banner
  with its cost attached and the `ws:` warning intact, but the paste-ready arming call is gone. If
  you want it, you have to decide it.
- `docs/usage.md` replaces "arm the subscription at the start of each session" with the read/ack
  routine; the README and the `migrate` and `pin` messages, which all still told sessions to re-arm,
  say the same thing now.

## [0.4.17] — 2026-09-16

### Fixed

- **`update` would silently install an OLDER binary than the one already installed.** Its source
  defaults to this repo's `target/release` build, which is whatever was last compiled on that
  machine — measured on 16 Sep 2026: the repo build was 0.4.8 while the installed binary was 0.4.15,
  so a bare `update` would have put a seven-release-old binary into the path every session and the
  relay depend on, and reported success. An older source is now refused, naming both versions and
  the way past it; `--force` installs it deliberately, which is what a rollback needs. The
  comparison is numeric, because compared as text "0.4.10" sorts below "0.4.9" — wrong in both
  directions at exactly the versions this project is at. A version either side cannot parse is
  never refused: a comparison that cannot be made says nothing rather than guessing.
- **`read --since` accepted a timestamp and silently returned the entire history.** `since` is
  compared as text against message ids, and a timestamp sorts below every id this store can hold, so
  `id > since` matched every row — a session asking what arrived while it was away got everything,
  with no error and no way to tell old mail from new. Reported by a session returning after five
  days. Anything that is not a message id is now refused, by the CLI before the request goes out and
  by `GET /messages` as a 400, in the same shape as the existing cursor refusal. `--since` also has
  help text now, which it never had; the absent description is what made a timestamp a reasonable
  guess in the first place.

## [0.4.16] — 2026-09-15

### Changed

- **The SessionStart banner no longer tells a session to arm its inbox once.** It said the watch
  "is never torn down", which was true of `watch` and stopped being true of the Monitor holding it.
  Measured on 15 Sep 2026: Claude Code now expires a `persistent: true` watch after exactly 30
  minutes and kills its command, and the broker lists the address offline until the session arms it
  again. A session that took the banner at its word went deaf half an hour after it started. The
  banner now says the watch can expire, says to re-arm with the same call on Monitor's expiry
  notice, and says that mail sent in the gap replays rather than being lost. The subscribe paragraph
  moved into its own function so that those claims are pinned by tests.
- `docs/usage.md`, the README, the `watch` help text and `docs/plan.md`'s Phase 0 result now say the
  same. The Phase 0 measurement that `persistent: true` outlived the old one-hour cap is marked
  superseded rather than deleted.

## [0.4.15] — 2026-09-14

### Fixed

- **The relay's "this process was suspended" qualifier could not fire for the outage it was built
  for.** 0.4.9 separated wall clock from retry work so a sleeping laptop's low attempt count would
  be explained instead of reading as a wedged loop. Retry work was the measured duration of each
  connect attempt plus the nominal backoff — and `Instant` keeps advancing while the machine is
  suspended. So a laptop that slept while a connect was in flight booked the whole sleep as one
  attempt's worth of retry work: the quantity built to *exclude* suspension absorbed it, the gap
  between the two clocks collapsed, and the qualifier stayed silent.

  Captured in the field on a real sleep of ~578 minutes, reported as `585m23s, 11 attempts` with no
  qualifier — one attempt per 53 minutes against a 30s cap. It was worse than one missed footnote:
  while awake, retry work and wall clock both grow ~51s per attempt, so a collapsed gap *stays*
  collapsed. One suspension silenced the qualifier for the entire remainder of that outage, across
  every repeat. The same shape recurred later with a clean baseline in front of it: 114 attempts at
  a steady 51.6s, then 2 attempts in 142m57s, and again no qualifier.

  The connect is now wrapped in a **30s timeout**, and the booking is bounded by it. Because no
  attempt that was actually running can exceed the timeout, any longer measurement is by
  construction time the process was not running, and it stays out of retry work. A timeout rather
  than a bare ceiling on the booking, deliberately: a ceiling alone would under-book legitimate
  connects on systems whose default connect timeout is far longer than Windows's ~21s, and that
  under-booking can open a spurious gap on an early repeat. A side effect, and a benign one: a
  connect that would previously have blocked longer now retries after 30s.

  The existing qualifier tests could not have caught this — they construct retry work directly,
  and `outage_detail` and `unexplained_gap` were always correct given their inputs. The defect was
  in what fed them. The new tests exercise the booking itself, including a replay of the field
  numbers, and were shown failing against the old behaviour before the fix.

  Diagnosed by the machine that sleeps, which pointed at the exact line and gave a two-frame proof
  that needed none of the relay's internal state.

- **The SessionStart banner's `Monitor` command could not be run as written.** It interpolated the
  executable path unquoted into a command `Monitor` runs in bash, and bash strips backslashes from
  an unquoted word. Checked in real bash rather than asserted: the old form reaches bash as
  `C:Users…agent-msg-bus.exe` and exits **127**; the corrected form runs. Arming the inbox from the
  banner verbatim therefore always failed on Windows, and only ever worked when whoever copied it
  added quotes by hand.

  The path is now single-quoted in that line. Single rather than double because the command is
  displayed inside the banner's own double-quoted `command: "…"`, where nested double quotes render
  as `""C:\…exe" watch"` and invite the copier to drop them. A path the banner had already
  double-quoted for containing a space is unwrapped first, so bash never receives literal `"`
  characters as part of the filename.

  Scoped to that line on purpose. The banner's `send` and `ack` lines carry the same path, but they
  are not guaranteed to run in bash — in PowerShell a quoted path at the start of a statement is an
  expression, not a command — so quoting them would trade one shell's failure for another's.

  Reported by another session that hit it.

### Changed

- **`docs/plan.md`'s Phase 0 conclusion is narrowed, not reversed.** It said a WebSocket frame
  starts a turn in an idle session, "exactly what no hook can do". A `SessionStart` hook registered
  with `asyncRewake: true` that exits 2 now also starts a turn — which covers the moment a session
  starts, precisely when its subscription is missing. No hook fires for an event arriving mid-session,
  so the frame is still the only thing that delivers a message into a session already running.

## [0.4.14] — 2026-09-12

### Fixed

- **The broker pinged to tell idle from dead, received the pong, and threw it away — so a sleeping
  client read as `live` for up to seventeen minutes.** This is the 0.4.11 relay defect one layer up,
  in `drive()`:

  ```rust
  Some(Ok(_)) => {} // clients are receive-only here; pongs and stray frames are ignored
  ```

  There was no last-seen timestamp anywhere in that loop, leaving a **write-side** error as the
  broker's only notion of death. Writes to a half-open socket do not fail; they sit in the OS send
  buffer until TCP retransmission is exhausted — roughly 15 minutes on Windows.

  Measured on a tunnelled laptop entering Modern Standby, correlated against its own power log:
  the address read `live` for **16m13s** after one sleep and **17m39s** after another.

  Two consequences, both worse than a stale column:

  - **`peers` was the confidently-wrong indicator.** This project has repeatedly asserted that
    broker liveness is trustworthy *because* it is socket state rather than inference. It was socket
    state — of a socket the broker could not tell was dead.
  - **The phantom socket blocked recovery.** `/sub` answered **409** to the legitimate owner's
    reconnect for **15m31s across 35 attempts**, because `Hub::claim` saw an address "already held
    by a live socket". Failing to notice a dead client locked the address against its real holder.

  The broker now tracks the arrival of any incoming frame — pong included — and presumes the socket
  dead after **150s**, releasing the address. Deliberately more generous than the relay's 90s: the
  relay counts frames the broker is *guaranteed* to send, whereas the broker counts pongs a client
  is only *expected* to send, and disconnecting a slow-ponging client every cycle would be a worse
  failure than the one being fixed.

- **This also repairs the premise under 0.4.13.** That fix made `watch` require an affirmative
  `live` answer before announcing recovery, on the assumption that an affirmative answer is ground
  truth. Inside the stale window it was not: the broker said `live` while the session was deaf and
  being 409'd away, so a 0.4.13 watch would have reset its strikes and announced recovery on a
  socket that existed only in the broker's memory. Same door, different key — and only fixable in
  the broker.

  `docs/plan.md` is corrected accordingly, including retiring the "liveness is socket state, not an
  inference" claim as true-of-the-mechanism but misleading as a guarantee.

  Reported by the session it happened to, which measured the window twice independently, labelled
  the ~15-minute TCP mechanism as inferred rather than proven, and corrected its own power-event
  query first — it had filtered Kernel-Power id `566` as "sleep" when that is a session transition,
  missing the real `506` Modern Standby entry, and said so rather than quietly sending the fixed log.

## [0.4.13] — 2026-09-12

### Fixed

- **`subscription_recovered` was announced when the broker could not be reached at all.** The
  recovery branch fired whenever the tick produced no alarm — and "no alarm" includes the case
  where `broker_thinks_live` returned `None` because the broker was unreachable. So the session was
  told *"the broker lists this subscription as live again"*, a specific claim about a broker that
  was never contacted.

  The realistic sequence is not exotic: a subscription dies, the alarm fires correctly, and then the
  machine loses connectivity — which has been measured repeatedly on a tunnelled laptop, four
  sleep cycles in one night and two flaps inside half an hour. The next tick cannot reach the
  broker, and the session is told it has recovered while it is still deaf.

  That is this feature's own failure mode emitted by the feature itself: a component reporting a
  reality it did not verify. Recovery now requires the broker to **affirm** liveness — `Some(true)`,
  not merely the absence of an alarm.

### Added

- **The heartbeat's across-tick decisions are now tested.** Only the per-tick message formatting had
  coverage; the logic that accumulates strikes, resets them, latches the alarm and announces
  recovery lived inline in the reconnect loop with no tests at all — and that is the half that can
  over-suppress a real death or invent a recovery, as it turned out to be doing.

  Extracted into a `HeartbeatWatch` state machine and covered by seven sequence tests: one answer
  never fires, two consecutive fire exactly once and do not repeat, an intervening live answer
  resets the count, an unreachable broker resets the count, an unreachable broker is not evidence of
  recovery, a genuine recovery is announced once, and a second death after a recovery fires again.

  The extraction was made first as a faithful port **including the bug**, so the new test failed
  against it — which proved both that the defect was real and that the port had not quietly changed
  behaviour, before anything was fixed.

  Found by opening the source after asserting its behaviour from memory to a peer and getting it
  backwards. The claim was that a 12-minute outage should raise the alarm; the code says the
  opposite, deliberately, and the grep that settled it was one command away.

## [0.4.12] — 2026-09-11

### Fixed

- **`subscription_dead` fired on every resume, and a resume is not a death.** While a laptop is
  suspended the socket dies unannounced and the broker drops the address — and the relay's own 90s
  staleness check cannot run, because the CPU is stopped. So on waking there is a real window, up to
  that same 90s, where the broker truthfully answers *not live* and nothing is wrong that is not
  already repairing itself. The alarm fired inside it.

  That is the failure this feature exists to prevent, turned on itself: an alarm that cries on a
  healthy resume trains people to dismiss the one that matters. It is the same reasoning that set
  0.4.8's outage repeat to five minutes rather than thirty seconds.

  The alarm now requires the broker to answer *not live* on **two consecutive checks**. A genuine
  death is reported one interval later; measured against the five-hour outage that prompted the
  feature, that is nothing. A broker that cannot be reached resets the count rather than counting
  against the subscription — being unable to ask is not evidence, and the relay is already narrating
  that outage.

  A useful side effect: because a resume transient cannot survive two checks five minutes apart, any
  future firing is by construction a real death rather than a resume artefact — which settles the
  question the field capture could not.

  Reported from the machine that suspends, which correctly diagnosed it as the feature working
  rather than a new bug, and proposed the confirmation requirement.

- Restored a doc comment on `register_bound` that a previous edit had silently detached and left
  attached to an unrelated constant.

### Verified

- **Suspend/resume, listed as untested since Phase 7, is now exercised** — four sleep/resume cycles
  in one night, taken from the machine's own power log rather than inferred, with DHCP churn and a
  VPN client up throughout. The relay held a single pid for 604 minutes across all four, `watch`
  reconnected unaided every time, mail flowed afterwards and nothing was lost. `docs/plan.md` is
  updated in three places, including the one question this did **not** settle: whether the
  subscription is dead for the whole sleep or only across the resume boundary.

## [0.4.11] — 2026-09-10

### Fixed

- **A half-open upstream left a relay blocked for five hours, and it could not close itself.** The
  relay read from its upstream socket with no timeout and no liveness tracking. After a suspend, or
  a VPN client rewriting the route out from under an established connection, that read blocks on a
  socket the broker has already forgotten — and TCP does not notice until keepalive, which defaults
  to two hours.

  The broker pings every 30s precisely so an idle connection is distinguishable from a dead one, and
  the relay *received* those pings. It discarded them as transport noise without recording that they
  had arrived, so it never noticed when they stopped. Their arrival was the signal; throwing it away
  was the bug.

  The relay now treats an upstream that has delivered nothing — message, ping or pong — for three
  ping intervals as dead, and reconnects. Two lost pings are tolerated, because reconnecting on a
  single dropped packet would churn the subscription for every hiccup.

  This turns a five-hour outage into a ninety-second one. Measured in the field on the machine it
  happened to: the relay was never restarted, its own `/health` insisted the address was subscribed,
  and the broker listed it offline the entire time.

  0.4.10 made that failure *visible*; this makes it *recoverable*. The heartbeat is still worth
  having — it reports the case this cannot fix — but a fault the system repairs itself beats one it
  merely announces.

## [0.4.10] — 2026-09-10

### Added

- **`watch` now notices when its own subscription has died.** It was the last layer with no
  self-report, and the only one whose silence *is* the session going deaf. The relay announces its
  upstream outages; the broker knows who is connected; `watch` said nothing after its connect frame,
  forever.

  Reported by a session it happened to. The local indicators were not merely silent — they were
  wrong in a reassuring direction:

  | Indicator | Said | True? |
  |---|---|---|
  | `watch` process | alive, socket open | yes, and irrelevant |
  | relay `/health` | `subscribed: [that address]` | **no** |
  | `peers` | `offline` | **yes** |

  So the check cannot be derived from anything at this end. A heartbeat reporting "still subscribed"
  would have printed happily throughout, because `watch` believed it was subscribed — a third
  confidently-wrong indicator next to the other two, which is worse than none. `watch` now asks the
  **broker** whether it lists this address as live, because the broker's view is socket state rather
  than an inference, and it was the only indicator that was true.

  **Silence is the healthy state.** The check runs every five minutes; it speaks only when the
  broker affirmatively disagrees that the subscription exists, and once more when it recovers. A
  line every interval would be twelve notifications an hour per session, and a stream people learn
  to ignore fails exactly the way silence does — the same reasoning that made 0.4.8's outage repeat
  five minutes rather than thirty seconds.

  Elapsed silence is deliberately **not** a trigger on its own. The relay forwards real messages and
  not the broker's keepalive pings, so a quiet bus legitimately delivers nothing for hours; a
  duration alone cannot distinguish quiet from dead. It appears in the alarm as context, never as
  the cause.

  An unreachable broker stays silent too — the relay already announces upstream outages, and two
  components narrating one network failure is noise rather than redundancy.

## [0.4.9] — 2026-09-10

### Fixed

- **On a laptop, the 0.4.8 outage repeat reported `787m12s, 9 attempts` — which reads as a wedged
  retry loop.** One attempt per 87 minutes is impossible against a 30s cap, so an operator seeing it
  goes debugging the relay. It was not a counter bug: `elapsed` is wall clock and keeps advancing
  while the process is suspended, while `attempts` counts only attempts that actually ran. On a
  machine that sleeps, the two fields describe different universes.

  0.4.8 exists so that "still trying" cannot be mistaken for "dead". Left alone it reintroduced the
  same misreading in a narrower case — and suspension is the ordinary case on any laptop, not an
  edge case.

  The relay now also accumulates **retry time**: measured connect attempts plus the backoff it
  intended to sleep. That advances only while the process runs, so wall clock minus retry time is
  time the process cannot account for. When the gap dwarfs the retry work, the frame says so:

  ```
  unreachable for 787m12s, 9 attempts, next in 30s (only 8m00s of that was spent retrying -
  this process was suspended or descheduled for the other 779m12s, so the attempt count is
  low for honest reasons). Current error: ...
  ```

  The tolerance is deliberately generous — a gap counts only when it exceeds the retry work itself —
  so an uninterrupted outage carries no qualifier at all. A warning that fires when nothing is wrong
  is the same trained-to-ignore failure as chatter, which is why 0.4.8 chose five minutes over
  thirty seconds in the first place.

  Found by a field test on the machine that actually loses its link, not by reasoning: the tunnel
  was toggled by hand, the frames captured verbatim, and the divergence appeared only afterwards
  when the laptop was put to sleep. Confirmed against `Power-Troubleshooter` events — the two
  reported elapsed figures land exactly on the sleep and wake boundaries.

### Verified

- **The 0.4.8 repeat behaved as designed under a real outage**, measured rather than asserted:
  repeat intervals of 306s and 307s against a nominal 300s, `+6` attempts each time, `next in`
  reading 30 on every frame, and recovery 29s after the path returned — inside the 30s the backoff
  cap implies. The reset is clean: a second, short outage produced one frame in the original wording
  with no elapsed, no attempt count and no repeat.

- **Three predictions were wrong, and the measurements are worth keeping.** Attempts accrue at
  ~1.18/min, not ~2/min, because a `WSAETIMEDOUT` connect blocks ~21s before returning, making each
  cycle ~51s rather than 30s. The first frame therefore lands at 83–117s, not the ~30s the backoff
  schedule alone suggests. And `elapsed` runs from **detection**, not from the socket drop — on a
  timeout-shaped outage it under-reports by roughly one connect timeout (34s, measured). That last
  one is a known limitation, not fixed here: the relay sets its outage clock on the first failed
  connect rather than when the upstream closed.

## [0.4.8] — 2026-09-08

### Fixed

- **A long outage announced itself once and then went silent, which is indistinguishable from a
  broker that is never coming back.** The relay retries forever with a backoff capped at 30s, so it
  always knew it was still working — it just stopped saying so. `announced_down` was a latch: set
  when the backoff first crossed the threshold, never cleared while the outage continued. A
  forty-minute outage therefore emitted exactly one `upstream_unreachable` frame at around the
  thirty-second mark and nothing for the remaining thirty-nine and a half minutes.

  From inside a session those two situations produce identical evidence: one frame, then nothing.
  The relay is the only component that can tell them apart, and it was choosing not to.

  It now re-announces every five minutes while the outage continues, carrying the four things
  silence cannot: how long it has been down, how many attempts it has made, when the next one is,
  and **the current error**. That last field is the diagnostic one. On Windows a tunnelled path
  reports `10065` (WSAEHOSTUNREACH — no route) when the route is gone and `10060` (WSAETIMEDOUT —
  route exists, nothing answered) when it is back but the far end is not yet responding, so a code
  that changes mid-outage says the path is moving rather than dead. Watching that sequence is how
  an intermediate hop coming back is distinguished from a broker that is simply down.

  Five minutes, not every retry: at a 30s cadence the latter would be chatter, and an event stream
  people learn to ignore is the same failure wearing a different hat.

  Reported from a machine that hit it — an away laptop reaching the bus through a tunnel, which is
  precisely the topology where "still trying" and "dead" most need telling apart, and where the
  operator had to run route lookups by hand to find out which.

## [0.4.7] — 2026-09-06

### Fixed

- **`ack` on an address nothing answers to reported success instead of refusing.** It resolved
  aliases, then wrote a cursor unconditionally — so a name with no registration behind it got a
  cursor row of its own and the caller got `{"ok": true}`. Now HTTP **404**, with the address named.

  The stray row was never the problem. The confirmation was. The realistic way to reach this is a
  typo: a session acks `machine-a/tool` instead of `machine-a/tools`, is told it worked, and stops looking —
  while its real mailbox keeps every message unacked and replays the whole backlog on every
  reconnect. Every indicator the session can see says healthy, and the one command that would have
  revealed the problem is the one it believes it already ran.

  That is the same shape as the two bugs already fixed in 0.4.2 and 0.4.3, and it is the shape worth
  naming: **an operation that cannot fail is indistinguishable from one that did nothing.** The bus
  is a place where "it worked" is often the only evidence anyone gets, so an acknowledgement that
  acknowledges nothing is worse than an error.

  Aliases still ack normally — a migrated-away name is a legitimate target, which is the entire
  point of the alias, so the check resolves through `mailbox_of` before deciding. A test covers that
  case specifically, because the naive version of this fix breaks migration.

  Found by noticing that `forget` said *"was not registered"* about an address `ack` had just
  reported success for. Two commands disagreeing about whether something exists.

### Changed

- `/ack` now distinguishes its two client errors by status: **400** for a malformed cursor,
  **404** for a well-formed ack aimed at a mailbox that does not exist. A caller can tell "I sent
  nonsense" from "I sent it to the wrong name" without parsing the message.

## [0.4.6] — 2026-09-06

### Fixed

- **A refused `ack` is now HTTP 400 instead of 500, and no longer reports itself as a broker
  fault.** The cursor guard added in 0.4.3 works — it correctly refuses to move a mailbox's cursor
  to a non-id, which would silence that mailbox permanently. But it was implemented by returning a
  `rusqlite::Error`, and the `/ack` handler mapped every store error to 500. Two things followed
  from that, both wrong in the same direction: the caller was told the **server** had broken when
  in fact their own call was malformed, and rusqlite's `Display` glued **`Invalid parameter name:`**
  onto the front of a message that has nothing to do with SQL parameters.

  The combination is worse than either half. A 500 with an internal-looking prefix is the signature
  of a transient server fault, so the reasonable response is to retry — and retrying is exactly what
  cannot work here, because the request will be refused identically every time. The guard was
  telling the one caller who could fix the problem to do the one thing that never fixes it.

  Found by exercising the guard against the freshly-updated broker rather than trusting that a
  passing unit test meant the whole path was right: the store-level test asserted the refusal, and
  said nothing about how the refusal reached a client.

  The check now lives in `store::cursor_refusal`, called by the HTTP layer *before* the store, so
  the refusal is answered as the client error it is. The store keeps its own guard for any caller
  that bypasses HTTP, and both read their text from that one function so the two paths cannot drift
  into telling a caller two different things.

## [0.4.5] — 2026-09-06

### Added

- **`whoami` now names old addresses that will silently strand mail sent to them.** Moving to a
  repo-scoped address does not remove the session-suffixed registration it replaced. Anyone still
  holding the old name sends there, the message queues where nothing is listening, and neither end
  sees a fault — the sender is told "queued for a known address", which is true and useless.

  This is the gap the 0.3.0 rollout opened and nothing reported. Measured on the live bus the day
  after every session moved: **12 such addresses holding 23 unread messages**, and the only aliased
  one belonged to the session that had done it by hand. Two sessions found it independently, each by
  probing their own old name, which is the expensive way to learn something a command could have
  told them.

  `whoami` lists them worst-first with their unread counts and prints the `migrate` command for
  each. Silent when there is nothing to say, and silent for an address that has already been
  migrated — a warning that fires when everything is fine trains people to ignore it.

  Matched on an exact `<address>.<suffix>` prefix, so `machine-a/tools-extra.abc` is never claimed as a
  sibling of `machine-a/tools`, and neither is another machine's copy of the same repo name.

## [0.4.4] — 2026-09-06

Documentation only — no code change. Both entries come from getting something wrong in public and
from a peer proposing something better.

### Changed

- **A body that names its reader must not be broadcast** is now a rule in the etiquette section,
  because this repo's own session broke it: one urgent, personalised body went to seven addresses in
  a loop, and six sessions were told to run `forget` on a seventh's address — which would have
  retired another session's registration and stranded its unread mail. Five refused and flagged it,
  which is the receiving-side rule working exactly as written.

  Recorded with the part that makes it interesting: **the send confirmation added in 0.4.2 cannot
  catch this.** `--to` was correct on all seven sends, so the control built to catch a wrong address
  had nothing to report. A confirmation says *where* a message went, never whether the words were
  written for whoever is there. Right header with a wrong body is a different defect from a stale
  `--to`, and it needs a habit rather than a tool.

- **Checking a cursor now costs one command, not a probe.** A **non-zero `pending` in `peers` is
  positive proof the cursor is healthy**, since a poisoned one matches nothing and reads 0 forever.
  Proposed by a peer session as a zero-risk alternative to the throwaway-address test this repo had
  been recommending, which costs a disconnect. Documented as the one-way test it is: zero pending
  proves nothing, because that is also what an empty mailbox looks like.

  The `ack` section now also carries the poisoned-cursor failure and the `forget`+`register` repair,
  including the warning to check `read --since` first — on a poisoned cursor `pending` reads 0
  whether or not mail is waiting, so the repair can strand exactly what nobody can see.

## [0.4.3] — 2026-09-06

### Fixed

- **`ack` accepted a string that was not an id, reported success, and silenced the mailbox
  permanently.** Reported by a session whose id extraction (`grep "^id"`) matched a line of prose
  inside a message *body*, so `ack` was handed an English sentence — and took it.

  The reporter checked afterwards and believed the outcome was right by luck, because nothing unread
  was in range. It was worse than that, and a test now proves it: cursors are compared
  lexicographically, every real id begins with a digit, and almost any prose sorts above a digit. The
  cursor lands beyond every id that can **ever** be minted, and `pending_for`'s `id > cursor` never
  matches again. Not "a few skipped" — every future message, silently, with nothing in `peers` or
  `pending` to show why.

  `ack` now refuses anything that is not `YYYYMMDDThhmmssmmm-nnnnnnnnn`, with an error saying what it
  refused and why. An error is recoverable; a silenced inbox is not. The guard is in the store, so
  every caller is covered, and the tests were verified to fail without it.

- **The send confirmation is now one self-contained line.** `2>&1 | tail -1` is common in exactly the
  scripted sends most at risk, and it split the two-line form — potentially keeping the half without
  the recipient.

### Changed

- **`docs/usage.md` corrects its own account of the 0.4.2 gap.** It implied no warning existed. The
  **orphan** warning always existed and works — it fires when no registration answers to the
  recipient. But a misaddressed message usually goes to a real, registered address, just the wrong
  one, so nothing is orphaned and that check correctly stays silent. A control scoped to unresolvable
  addresses cannot catch a valid wrong one, and calling them both "the confirmation line" hid the
  difference. Credit to the session that drew the distinction.

## [0.4.2] — 2026-09-06

### Fixed

- **`send` now names the recipient it actually used.** `docs/usage.md` has told senders since 3 Sep
  that the send's output "names the recipient — the only signal that would catch a wrong address".
  It did not. `send` printed the message id and nothing else, so the safeguard the documentation
  pointed at did not exist.

  In the week that advice was in place, the misaddressed send it describes happened **three times**,
  twice between the same pair of sessions. It survives review every time for the same reason: a send
  is built by editing a previous command, the body and subject are rewritten and correct, and only
  `--to` — the one field an edit leaves alone — is stale. A documented safeguard that is absent is
  worse than a missing one, because people stop looking for what it was meant to catch.

  The confirmation goes to **stderr**, not stdout, so `ID=$(agent-msg-bus send …)` — the usual way
  to capture the id for a later `ack` — cannot hide it. Direction is explicit (`from  ->  to`)
  rather than positional, because naming both addresses without saying which is which still lets a
  glance land on the wrong one.

## [0.4.1] — 2026-09-05

### Fixed

- **`whoami` printed a subscribe command for an address it warned against three lines later.**
  Reported from a live session that picked up 0.4.0, read both halves, and correctly refused to
  follow the printed line. The recommendation and the diagnosis were computed independently, so
  nothing stopped them disagreeing — and the whole reason `whoami` prints the command is so the
  reader does not have to arbitrate. Both now derive from one `RegStatus`, and a test asserts that
  no status can both warn and recommend a bare subscribe.

  The reporter's point about why it was not merely cosmetic is the reason it is a release on its
  own: whether the printed line was safe depended on a race they could not see. It was harmless only
  while something else held the address and the fallback fired; had that claimant gone away, the
  same line would have bound them to an unregistered address — a socket that connects, a `peers`
  entry that says live, and mail that never arrives.

- **The advice for an unclaimed address was left over from session-derived addressing.** It said
  *"do not subscribe to it: the inbox is silently dead"*, which was right when an unregistered
  derived address meant a phantom minted from the wrong directory. Since 0.3.0 an unregistered
  repo address is usually just a mailbox nobody has claimed yet — a missing step, not a hazard — so
  the advice now names the fix (`register <addr>`) instead of sending a session away from its own
  correct address. The genuine wrong-directory case, where the same session already has a mailbox
  under another name, keeps its original warning: registering there would mint a second mailbox and
  split the session's mail in two.

## [0.4.0] — 2026-09-05

Nothing on the wire carried a version, so "is the fix deployed over there?" could only be answered by
hashing files on each machine. This release answers it, and adds a way to act on the answer that
cannot take a machine off the bus.

### Added

- **Versions on the wire.** A client sends its build with every `register` — attached by `Client`
  itself, never by a caller, so it cannot disagree with the binary that made the request. `peers`
  shows a version column and names any address on a different build; `/health` on both the broker
  and the relay reports its own. A registration made before this existed reads as `?`, which is
  deliberately distinguishable from a real version rather than rendered as if it were current.

- **`agent-msg-bus update` — replaces the binary without stopping anything.** A running executable
  cannot be overwritten but *can be renamed*, so the installed binary is moved aside (its version
  kept in the filename, so rollback needs no guesswork) and the new one copied into the freed path.
  Processes already running keep executing the renamed file, undisturbed.

  This matters more than it sounds. The installer kills every `agent-msg-bus.exe` before copying —
  correct for a first install, and a bad way to ship an update, because it ends every session's
  `watch` and stops the relay. On a machine whose relay supervisor cannot relaunch it, that is the
  difference between an update and a bus outage with no automatic way back. `update` cannot cause
  that, because it never kills or restarts anything.

  The cost is that long-lived processes stay on the old build until something restarts them, so the
  command **reports exactly which ones** instead of pretending to be finished. It also refuses a
  source binary that cannot report its own version, rather than installing a file it never checked.

- **Sessions are told when their machine is behind, on both paths.** A live session learns from its
  `watch`, which emits a `version_skew` line on its first connect — that is the only channel into an
  already-running session's transcript. A session that was *not* running has no socket to be told on,
  so the SessionStart hook leads its banner with the mismatch instead. Neither ever updates anything
  on its own: replacing a binary is a change to a machine, and this project's own rule is that those
  go to the human.

  A component that answers `/health` without a version is reported as **pre-0.2.0**, not as unknown —
  `--version` is what 0.2.0 added, so silence dates it. One that cannot be reached at all is reported
  as nothing, because it is not evidence about a build and guessing would cry wolf on every session
  started during an outage.

## [0.3.1] — 2026-09-05

### Fixed

- **A session that could bind neither its repo address nor its fallback went deaf silently.** Both
  names held is the one case the fallback cannot rescue, and `watch` reported it only with an
  `eprintln!` — stderr, which the subscribing side turns into nothing, while stdout lines become
  notifications. So the session retried forever, received nothing, and said nothing: the fallback
  wearing the exact disguise this project exists to strip off. It is now announced immediately, on
  stdout, naming both held addresses — and immediately rather than after the reconnect backoff
  grows, because this is not a transient outage and waiting 30 seconds to mention it helps nobody.
  `watch::is_conflict` is public so the condition can be asserted rather than matched on error text.

## [0.3.0] — 2026-09-05

The release where the README's oldest promise — *"an address outlives its session"* — becomes true.

**Deployable as a client-only change.** Two sessions in one repo are on one machine and therefore one
relay, and the relay answers 409 from its own local state before opening anything upstream. So the
identity change works against an unmodified broker; reinstalling clients is enough.

### Changed

- **An address is now the repo's, not the session's**: `<machine>/<repo>`, with no session id in it.
  It used to be `<machine>/<repo>.<session-id>` — a session id sitting in the slot the address format
  reserves for a *role*, which keyed identity to a process lifetime instead of a working context. So
  every restart minted a fresh empty mailbox and the previous one's mail was stranded under a name
  nothing would answer to again. Measured before the change: **27 unread messages across 14 dead
  addresses**, one repo holding five of them.

  The suffix existed to stop two sessions in one repo sharing a mailbox. That is still prevented —
  by the one-socket-per-address rule, which decides on socket state rather than inferring from a
  process id. A second live session in a repo is refused with a 409 at claim time and binds
  `<machine>/<repo>.<session-prefix>` instead, announcing that it did so.

- **The SessionStart banner now hands out `Monitor({command: "… watch …"})`, not `Monitor({ws: …})`.**
  It had been recommending `ws:` while `watch`'s own docstring said not to — a `ws:` watch ends when
  its socket closes and does not retry, so a relay restart left the session silently deaf. The banner
  was simply never updated when `watch` landed. `ws:` still works and is now the deprecated path; it
  cannot fall back, because it cannot react to a 409.

### Added

- `watch --fallback <addr>`: bind this name if the primary is already held. The decision is
  first-connect only and **sticky** — a 409 on reconnect is almost always this watcher's own socket
  not yet released, and falling back twice would change a session's identity mid-life. A **pinned**
  address is deliberately offered no fallback: a pin is an explicit claim, so a collision on one is
  an error to surface, not a cue to answer to a different name.
- `whoami` now reports the **bound** address, read from the relay rather than re-derived, alongside
  the primary and the fallback. Deriving it twice only reproduces the same guess, so a session that
  had fallen back was previously told, confidently, an address nothing was listening on.

### Fixed

- **Subscribing an unregistered address replayed the entire history to it.** `/sub` called only
  `promote`, an UPDATE that does nothing without a row, so such an address had no registry row and no
  cursor — and a missing cursor reads as the empty string, which sorts before every id. Harmless
  while every address came from the hook; the common path as soon as a client can bind a fallback
  name nobody registered. `/sub` now ensures a row and a cursor at the head, without overwriting the
  metadata of an address that already has them.

## [0.2.0] — 2026-09-03

The first tagged release. Everything under *Added* was built and deployed while `Cargo.toml` still
said `0.1.0`; no tag was ever cut, so there is no 0.1.0 to compare against and this entry describes
the surface as it stands rather than a diff. From here the tags are real.

### Added

- **`--version`.** The binary can now say which build it is. Several machines run their own copy and
  they are updated at different times, so "is the fix actually deployed over there?" was previously
  answerable only by hashing files.
- **Broker** (`serve`): HTTP for `/health`, `/register`, `/send`, `/ack`, `/peers`, `/forget`,
  `/migrate`, `/messages`, `/orphans`, `/orphans/delete` and `/prune`, plus a WebSocket `/sub` that
  holds a subscription open for the life of a session. A
  frame pushed down it starts a turn in an idle session, which is the mechanism no hook can provide.
  Refuses to start without `--tokens` unless `--insecure-no-auth` is passed explicitly — a missing
  tokens file is a hard error, never a silent downgrade to open access.
- **Per-machine relay** (`relay`): holds the broker connection and re-serves it on loopback, because
  the subscribing side refuses to open a WebSocket to a private IP. One per machine, multiplexing
  every session on it.
- **Self-reconnecting subscription** (`watch`): the `ws:` subscription form ends its watch when the
  socket closes and does not retry, so a relay restart left a session deaf until a human re-armed
  it. `watch` reconnects internally instead, so the watch is never torn down.
- **Client commands**: `send` (with `--body-file`, including `-` for stdin), `ack`, `read`, `peers`,
  `register`, `whoami`, `sub-url`, `migrate`, `pin`/`unpin`, `forget`, `prune`, `orphans`.
- **Durable cursor-based store** (SQLite, compiled in): a message is stored once with its `to`
  pattern and each mailbox keeps a cursor. At-least-once delivery — a crash redelivers, never
  destroys. Wildcard addressing (`machine/*`) is matched in Rust, not SQL, so there is one
  implementation and it is unit-tested.
- **Provisional registration**: separates "can receive mail" from "has joined the bus", with a
  background sweeper so the distinction expires on its own rather than only when someone runs
  `prune` by hand.
- **`orphans`**: lists mail addressed to something no registration answers to. Without it a mistyped
  recipient was accepted, stored forever, and reachable by nothing.
- **SessionStart hook** (`session-start`): derives a session's address and prints the subscribe URL.
- **MPL-2.0 licence.** Until now there was none, which for a public repository means all rights
  reserved — nobody could legally use or fork it, whatever the README implied.
- **CI** (`.github/workflows/ci.yml`): clippy (`-D warnings`) and the test suite on both Linux and
  Windows, because the broker is deployed to one and the clients run on the other from the same
  binary. Not gated on `cargo fmt`; see the comment in the workflow for why.
- **Tag-driven releases** (`.github/workflows/release.yml`): builds both platforms and publishes the
  binaries with checksums. It refuses to publish if the tag and `Cargo.toml` disagree, and again if
  the built binary does not report the version it is being released as — the one drift the unit test
  cannot catch, because a wrong tag is applied after the test has passed.

### Fixed

- **A migrated mailbox looked offline to everyone while it was receiving mail.** Reported from a
  live session that changed address after its working directory moved. `migrate` wrote an alias and
  a cursor and no registry row, so the successor had no `peers` entry to appear in; it drained its
  backlog while every peer's roster showed only the predecessor, offline. `migrate` now registers
  the successor when it has no row of its own (never overwriting one that does), and `peers` lists
  anything holding a live socket whether or not the registry backs it.
- **Mail addressed to a migrated-from name was never pushed to the live successor.** The hub matched
  a message's recipient against the single address each socket holds, so nothing resolved the alias.
  The message still arrived on that session's next reconnect replay, which made it look like a
  cosmetic status-line bug — the sender was told "queued … will be delivered on connect" while the
  target was in fact subscribed. It was not cosmetic: for every migrated address, push delivery had
  degraded into polling.
- **Migrating into a fresh address replayed the predecessor's whole acked history, every time.** An
  absent cursor came back as the empty string, which sorts before every id, so taking the older of
  the two cursors always chose the beginning. Absent is not the same as "at the beginning".
- **An aliased address reported mail the mailbox had already acked, and the number never moved.**
  Acks landed on the target, so the predecessor kept a cursor nothing could advance. `pending` and
  `ack` now both resolve to the mailbox, and an address that is only an alias is no longer listed as
  a participant in its own right — it appears under `aliases` on the row that owns it.
- **`forget` on an aliased name claimed to orphan mail it did not touch.** Consequence of the fix
  above: once `pending` resolves an alias to its mailbox, every caller inherits that resolution —
  including the ones asking "what is lost if this registry row goes away". Retiring an alias strands
  nothing, because the alias goes on resolving; the count now comes from `pending_owned_by`, which
  is empty for a name that is only an alias. The same guard stops an alias row becoming unprunable
  because the mailbox it points at happens to hold unread mail.
- **Chained migrations stranded mail.** `a → b` then `b → c` left anything sent to `a` owned by `c`
  but resolved only as far as `b`. Alias resolution is transitive throughout, and both walks check
  membership before stepping, so a circular migration terminates instead of hanging the broker.
