# Running a broker

Everything needed to deploy and operate `agent-msg-bus`. Like [`usage.md`](usage.md), this page is
**deliberately free of any particular deployment's addresses, hostnames or machine names** — it
describes how to run the software, not where one instance of it happens to live. Substitute your own
values for `<BROKER_HOST>`, `<LAN_CIDR>` and the like.

**Architecture in one line:** one **broker** (HTTP + WebSocket, SQLite) that every machine reaches
over the LAN, and one **relay** per client machine that re-serves the broker on loopback, because
`Monitor` will not open a WebSocket to a private IP. See
[usage.md → The one thing to understand first](usage.md).

---

## 1. Build

```bash
cargo build --release      # target/release/agent-msg-bus
cargo test                 # run before shipping
```

One static-ish binary; no runtime dependencies beyond glibc.

> ⚠️ **Check glibc before you ship the binary, not after.** It is dynamically linked, and a build
> host with a newer glibc than the target produces a binary the target cannot load. Verify:
>
> ```bash
> objdump -T agent-msg-bus | grep -o 'GLIBC_[0-9.]*' | sort -uV | tail -1   # required
> ldd --version                                                             # available on target
> ```
>
> The required version must be **≤** the target's. Build on the older platform, or statically link.

**There is no upstream release to download** — first-party code means integrity is a checksum you
carry through every hop rather than a published `checksums.txt`. `sha256sum` at build, after copy,
and again in its final location; the last hop is the one that matters.

---

## 2. Broker

Run it as a **dedicated unprivileged user**, never root.

| | |
|---|---|
| Binary | `/usr/local/bin/agent-msg-bus`, mode `755` |
| Tokens | `/etc/agent-msg-bus/tokens.json`, owned by the service user, mode **`600`** |
| Data | `/var/lib/agent-msg-bus/bus.db` (SQLite, WAL — also `-wal` and `-shm`) |
| Listen | `:9450` |

### Tokens

**Generate on-box and never echo them.** One token per client machine:

```bash
umask 077
openssl rand -hex 24        # per machine, written straight into tokens.json
chown <svcuser>:<svcuser> /etc/agent-msg-bus/tokens.json
chmod 600 /etc/agent-msg-bus/tokens.json
```

> 🔴 **`tokens.json` is read once, at startup.** Adding *or revoking* a token requires
> `systemctl restart agent-msg-bus`. **Revocation is not instant otherwise** — this is the one to
> remember, because a revoked-but-still-working token is a silent failure of exactly the control you
> were trying to exercise.

### Each token acts for its own machine

A token belongs to the machine it is keyed under in `tokens.json`, and an address to the machine
before its `/`. `--token-binding` decides what happens when a token acts for another machine's
address: sends under its name, acks its mailbox, registers, migrates or forgets it, deletes orphaned
mail addressed to it, or subscribes to it.

| Mode | What happens |
|---|---|
| `warn` (default) | It goes through as before. The reply carries `binding_warning`, the client prints it, and the broker logs it. |
| `enforce` | `403`, naming both machines. Nothing is stored or changed. |

- **The key names must be exactly the machine names your clients use** (`"machine": ...` in each
  client's config). A key that differs locks that machine out of every write the day `enforce` goes
  on. Run `warn` first and watch for warnings.
- Sending **to** another machine is never bound; that is what the bus is for. Reading
  another machine's mail has a limit of its own, below. Every valid token may list `peers`, as senders
  use it to find addresses.
- With `--insecure-no-auth` there are no tokens, so nothing is bound.

### Each token reads its own machine's mail

`--read-binding` is the same idea for reading, with its own switch: neither turns the other on. It
covers `/messages` (`read`), `/orphans` (which shows whole messages) and `/prune` (which retires
stale addresses).

| Mode | What happens |
|---|---|
| `warn` (default) | Every read answers as before, and the reply says nothing. The broker logs a line `read binding, let through (warn) on /<route>` naming the machines. |
| `enforce` | `read` of another machine's mailbox, or of a pattern in the machine part, is a `403`, and so is `remind --list` for its address. `orphans` lists only mail to or from the token's machine, and `prune` retires only that machine's addresses; each leaves the rest out without saying so. |

- **`--read-enforce <machine>`** enforces it for that machine's token whatever `--read-binding`
  says, and may be given more than once. Use it for a token that is less trusted than the rest, such
  as one used from outside your network, while the others are still only logged. A machine with no
  token in `tokens.json` ends the start, so a mistyped name cannot leave that token unlimited. So
  does `--insecure-no-auth`, where there is no token to limit.
- **The limit is off until the broker's host sets it.** Updating the binary changes nothing but the
  log: the flag goes on the `ExecStart` line the service really runs with, which is the drop-in's
  when a drop-in repeats it (`systemctl cat agent-msg-bus` shows both).
- **Before `--read-binding enforce`,** read the log for a while and look for the `read binding` lines:
  each is a read that would stop working. An administrator who runs `orphans` or `prune` for every
  machine needs to do it from each one.
- **Not covered:** `/pending` and `/status` follow `--token-binding`, and `peers` is open to every
  token.

### Broadcast groups and send lists (`group`, `--limit-sends`, `--requests-to`)

Design and reasons: docs/broadcast-groups.md. The lists live in the broker's database and are read at
every send, so the commands below, run on the broker's host on its database file, take effect on a
running broker at once. Add `--db <file>` if the service does not use the default `agent-msg-bus.db`;
a file that is not there is refused.

```bash
agent-msg-bus group add group/home machine-a/repo          # a member: repo address or machine-a/*
agent-msg-bus group remove group/home machine-a/repo
agent-msg-bus group add send/machine-a/env-1 machine-b/repo # a recipient a limited sender may use (or group/home)
agent-msg-bus group list [<list>]
agent-msg-bus group requests [--all]                        # what is waiting, with its approve line
agent-msg-bus group approve <id> --expect "<list> <action> <entry>"
agent-msg-bus group refuse <id>
```

- **A group is `group/<name>`, a send list `send/<sender address>`.** Session addresses and other
  groups are refused as members; a send list takes exact addresses and groups, never a pattern.
- **`group/` is a reserved machine name.** `tokens.json` with a machine called `group` ends the start.
  Nothing registers, subscribes, migrates or sends as an address under it.
- **`serve --limit-sends <machine>`**, repeatable, limits that machine's token to its senders' lists.
  A machine with no token, or `--insecure-no-auth`, ends the start. It also holds the token to its own
  machine's addresses (as `--token-binding enforce`) and to its own machine's mail (as
  `--read-enforce`), whatever those are set to: otherwise it could send as another machine's address
  to get a receipt or notice to someone, or read what the roster hides. A sender with no list reaches
  nobody, and a limit of a machine also applies to a sender of that machine named by another token. A
  timer is checked again when it comes due and dropped (logged) if the list no longer allows it.
- **A request** (`group request ...` on a session) is stored `waiting` and changes nothing. With
  **`serve --requests-to <address>`** the broker sends that mailbox one message per new request, from
  `broker/request`: the id, who asked, the asker's words marked as theirs, and the exact approve line.
  Without it requests are stored and nobody is told (`group requests` lists them). At most 5 requests
  wait per asker and 15 per machine.
- **Approving is a host command only; no route on the network approves or refuses.**
  `group approve <id> --expect "..."` needs `--expect` to equal what the request says (`group requests`
  prints it); a mismatch changes nothing and prints what the request really says. It makes the change
  and marks the request approved in one transaction. A request no longer waiting, or an unknown id,
  fails. `group refuse` only marks it. The running broker sends the asker the answer within a second
  (the host command writes no message, as the broker is the only writer of messages).
- **Every new entry is reported.** With `--requests-to`, the broker looks once a second for entries it
  has not reported, on groups and send lists alike, and sends that address one message (kind `request`,
  from `broker/request`) naming them: the list, the entry, when it was added, and `approved request <id>,
  asked by <asker>` or `added at the host, no request`. So an approval that skipped the confirmation
  prompt, a `group add` run while the broker was down, and a row written straight into the database are
  all seen. At most 50 are named and the rest counted.
  - Each entry is reported once, across restarts; one removed and added again is reported again. The first
    start with the flag reports every entry already there.
  - Not reported: a removal, approving an entry that is there already, and an entry added and removed
    again before the broker looked. The report comes after the change and prevents nothing. It is no
    defence against someone who can write the database, who can also mark an entry reported.
- **Rolling back:** the database gains three tables and a nullable column, so an older broker opens it.
  It stores mail to `group/home` for nobody, lists it as an orphan, and `orphans --delete` can remove it.

### Draining a gone session's mail (`--drain-after`)

`serve --drain-after 30m` turns the drain on; without the flag nothing drains (`--drain-after` with
no value means 30m). A session address that subscribed as a member of its repo mailbox, and has had
no live connection for the grace, has its unread mail copied into the repo mailbox and its name
aliased to it (`docs/session-mailboxes.md`, "The drain"). The broker logs a `drain:` line for each.

- **The clock is wall time kept in the database**, set when the last connection on an address goes
  (a close, or the 150 s silence watchdog), so a restart keeps it. An address that was connected
  when the broker died has no time on record; its clock starts at the first sweep after the restart.
- **The sweep looks every half grace, at most once a minute.** It compares wall-clock times, not
  `Instant`, so a machine that slept drains what is due when it wakes.
- **Only a session address drains**: `<repo>.<8 lower-case hex digits>`, subscribed with
  `member_of=<repo>`. A pinned name (`<repo>.<role>`) and the repo address never get a clock.
  The broker logs a line when a subscriber names a repo it is not a session address of.
- **Turning it off again** stops new drains; an address already drained stays aliased to its repo
  until it subscribes again.
- **Schema.** Four columns on `messages` (`drained_from`, `original_id`, `handled_by`, `handled_at`)
  and a `drainable` table, added in place on an existing database.

### Rolling out session addresses (0.5.0)

From 0.5.0 a client derives a per-session address (`usage.md`, *Session addresses*) only when the
broker's `/health` reports 0.5.0 or later, so **upgrade the broker first**. Until it is upgraded, a
0.5.0 client keeps the repo address and everything works as before; nothing needs switching off.

- **The gate is one constant**, `hook::SESSION_ADDRESS_MIN_BROKER`, checked by the hook, `whoami`,
  `read`/`ack` of a session-shaped name, and the relay.
- **The client checks the relay too.** The hook, `whoami`, `read`/`ack` and `watch` ask the machine's
  relay `/health` as well, and use session addresses only when it also reports 0.5.0 or later. After
  upgrading the broker, **restart the relay** (a decision for its machine): until then sessions keep
  the repo address and the banner names the relay as the reason.
- **Read-only sessions drain.** The drain clock of a session address that was registered with its repo
  runs from its last register, read, ack or socket event, so a session that never subscribes is drained
  too once it has been quiet for `--drain-after`.
- **The relay** asks its upstream's `/health` before every connect that carries `member_of`, and does
  not connect below the gate: it sends the session a `_relay` frame `upstream_too_old` naming the
  broker's version and retries (1 s, doubling to 30 s) until it is upgraded. A subscription with no
  `member_of` is not checked. A relay at 0.5.0 behind an older broker therefore serves ordinary
  sessions as before and refuses only members. Restarting a relay is a decision for its machine.
- **Mixed fleets are fine.** An older client reads the repo address as before, and still reads the
  repo mailbox; only mail sent to a session address is invisible to it. Sessions that read their
  own mail through `read <session address>` (the inbox mod) need the 0.5.0 client on that machine.
- **Wake for repo mail** (`"wake": true` on one member's frame) is a broker behaviour from this
  change, and needs no setting. It is the longest-connected live member.
- **Before the release commit**, `Cargo.toml` is still 0.4.x: a build from `main` reports that, no
  real broker opens the gate, and every client keeps the repo address.

### systemd, and the hardening trap

Standard hardening is correct here, with one caveat that will cost you an afternoon:

> ⚠️ **`ProtectSystem=strict` makes the entire filesystem read-only, including your data directory.**
> The service starts *successfully*, answers `/health`, and then fails the moment it tries to write
> to SQLite. You must grant the data path back explicitly:
>
> ```ini
> ProtectSystem=strict
> ReadWritePaths=/var/lib/agent-msg-bus
> ```
>
> "Healthy but cannot write" is the shape of this bug. The check that catches it is listing the data
> directory and confirming `bus.db` plus its `-wal` and `-shm` siblings actually exist — not a
> `systemctl is-active`.

---

## 3. Network

Allow **`9450/tcp` from your client subnet** (`<LAN_CIDR>`).

This can reasonably be **wider than a service whose only access control is network position.** Every
request here carries a per-machine bearer token and a bad one gets a visible `401`. Pinning to
single source IPs is also actively awkward when clients are DHCP workstations — the rule breaks on
lease change. Decide deliberately; do not copy a single-source-IP rule from a service that has no
auth of its own.

### Reverse proxy — optional, and humans only

A vhost in front of the broker is fine for opening `/health` or `/peers` in a browser. **Sessions
cannot subscribe through it**: the proxy resolves to a private address too, so `Monitor` rejects it
exactly as it rejects the broker. Do not present a vhost as the client endpoint for a *session*.
A machine's *relay* can use one, which is what the next section is for.

### A TLS front, for machines away from the broker's network

The broker speaks plain HTTP and never TLS. A machine that has to reach it from outside its network
(a laptop on a VPN or an overlay network, say) goes through a reverse proxy that terminates TLS and
forwards to `9450`. From 0.4.26 both client legs use it: the CLI and hook over `https://`, and the
relay over `wss://`. Sessions are unaffected: they still subscribe to their own machine's relay on
loopback.

On the client machine:

```json
{ "url": "https://<FRONT_HOST>:<PORT>", "machine": "<machine-name>", "token": "<this machine's token>",
  "ca_file": "<path to the private root's PEM>" }
```

- **`ca_file`** is needed only when the front's certificate comes from a private root. It names one
  PEM file, which is trusted *alongside* the public web roots. **The operating system's certificate
  store is not consulted**, so installing the root into the Windows store does not make this tool
  trust it. `--ca-file` and `AMB_CA_FILE` override the config, as `--url` and `AMB_URL` do.
  - **Check the root before naming it.** A root downloaded over plain HTTP can be swapped by anyone
    on the path, and whoever holds the swapped one can then read the token. Compare its SHA-256
    fingerprint (`openssl x509 -noout -fingerprint -sha256 -in <file>`) with one read on the host
    that holds the root, obtained over a channel you already trust.
  - A `ca_file` that is unreadable or holds no certificate is an error at once, naming the file. The
    relay refuses to start; a CLI command exits 1; the hook says so in the session's banner.
  - An untrusted certificate is reported with the setting that fixes it, rather than as a bare
    `UnknownIssuer`.
- **The proxy must pass WebSocket upgrades through** on `/sub`. Most do by default.
- **The token never appears in a URL.** A front usually writes every request URL to its access log.
  The CLI has always sent the token as `Authorization: Bearer`. From 0.4.26 the relay does too, and
  for an `https://` broker it sends it *only* there. The log still shows addresses (`/sub?addr=…`),
  which are not secret.

> 🔴 **Upgrade the broker first.** Brokers before 0.4.26 read the token on `/sub` only from the
> query string. They refuse a relay that sends it only in the header, which is exactly what a relay
> pointed at an `https://` URL does. A relay on plain `http://` still sends the query token as well,
> so upgrading a relay ahead of its broker breaks nothing until its `url` changes to `https://`.

> ⚠️ **The SessionStart hook gives each broker call 3 s.** TLS plus every proxy hop has to fit in
> that. If it does not, the session still starts, with a banner saying registration is UNCONFIRMED.
> Time a `/health` through the front before relying on it.

---

## 4. Client machines

Each machine that hosts sessions needs **its own token, its own config, and a relay running as a
service.**

```json
{ "url": "http://<BROKER_HOST>:9450", "machine": "<machine-name>", "token": "<this machine's token>" }
```

at `~/.agent-msg-bus/config.json`, **mode 600 / owner-only ACL**. A machine that reaches the broker
through a TLS front uses an `https://` URL and may need `ca_file` (see
[A TLS front](#a-tls-front-for-machines-away-from-the-brokers-network)).

Then the relay — `agent-msg-bus relay --listen 127.0.0.1:9451` — as a **service**:

- **Windows:** a Scheduled Task at logon. Use a `wscript` shim so no console window appears.
- **Linux:** a systemd unit.

> 🔴 **On systemd, set `Environment=HOME=/home/<user>` explicitly.** systemd does **not** derive
> `HOME` from `User=`, and the binary looks for `$HOME/.agent-msg-bus/config.json`. Without it the
> relay starts happily with **no config, therefore no token and no broker** — running, healthy-looking
> and completely disconnected. Same family as the `ReadWritePaths` trap: everything looks fine until
> the one path that matters is exercised.

> ⚠️ **Never let a session start the relay.** A session-started relay dies with that session and is
> invisible when it fails.

### Automatic updates

Three things keep a client machine current without anyone touching it. Details and the switches are
in [usage.md, "Keeping a machine current"](usage.md).

- **The binary** (client, hook and relay are one file): the SessionStart hook starts
  `self-update --auto` in the background, at most once per 6 hours per machine, which installs the
  latest GitHub release of `update_repo` if it is newer and verifies (the owner's SSH signature on the
  tag, the hash, the build's GitHub attestation for the tag's commit, then `--version` equal to the
  tag). A machine needs `ssh-keygen`, and `gh` logged in, or it skips the attempt
  ([usage.md](usage.md), "From the latest GitHub release"). A new **minor** waits until the broker reports it. Off: `AMB_AUTO_UPDATE=0` or
  `"auto_update": false`.
- **The relay** restarts itself onto a newer installed build. See below.
- **The mod** follows the `release` branch when the machine was set up that way:
  [claude-code-mod/README.md, "Following the latest release"](../claude-code-mod/README.md).

#### The relay restarts itself

Every 10 minutes the relay runs the installed binary with `--version`. When that is **newer** than
its own build it waits for a quiet moment (30 s with no frame forwarded to any session, or at most
10 minutes), logs `relay: restarting onto <version> ...` to its own log, and hands over:

- **Linux:** the relay `exec`s the installed binary with its own original arguments: same process id,
  same supervisor, the listening socket is closed by the exec.
- **Windows:** the relay closes its listener, starts the installed binary hidden (no console window,
  its own process group, outside the task's job if the job allows it) with the same arguments and
  `AMB_RELAY_SUCCESSOR=1`, which makes the child retry the bind for up to a minute. When the child's
  `/health` reports the new version the old relay exits. If the child is not serving within 20 s the
  old relay kills it, binds the port again, logs `the successor did not come up`, and never tries
  that version again.

Sessions' `watch` processes see the socket close and reconnect after their first backoff of one
second; mail sent meanwhile waits at the broker. **Measured** on Windows (3 runs, a real relay and
`watch`): the port was unanswered for about 12 ms (10 ms poll resolution) and a message sent the
moment the new relay answered reached the watch 1.08 s later.

Under the Scheduled Task of section 4 the old relay exiting ends the task's action; the 1-minute
repetition then starts the shim again, which finds the port served and exits 0. If the task's job
object takes the successor down with the action (not observed, not tested: the tests do not run under
Task Scheduler), the same repetition starts the new build within a minute.

Off: `AMB_RELAY_SELF_RESTART=0` or `"relay_self_restart": false` in the config file.
`AMB_INSTALLED_BINARY` names the binary to restart onto when it is not at the installer's location.

### SessionStart hook

```json
{ "type": "command", "timeout": 15,
  "command": "\"$LOCALAPPDATA/agent-msg-bus/agent-msg-bus.exe\" session-start" }
```

> ⚠️ **Use the POSIX `$VAR` form with forward slashes — not `%VAR%`, even on Windows.** Hook commands
> run through a POSIX shell where the cmd-style form does not expand, and **the hook then fails
> silently**, which looks exactly like a bus with no traffic rather than like a broken hook.

---

## 5. Verify

```bash
# WHICH BUILD IS THIS? Ask before reading anything else — every check below can pass on a binary
# that predates the fix you came here to confirm, and nothing on the wire reports a version.
agent-msg-bus --version

systemctl is-active agent-msg-bus
curl -fsS http://<BROKER_HOST>:9450/health

# it can actually WRITE — this is the check that catches ReadWritePaths
ls -la /var/lib/agent-msg-bus/            # expect bus.db, bus.db-wal, bus.db-shm

# auth is real
curl -s -o /dev/null -w '%{http_code}\n' -H 'Authorization: Bearer wrong' \
  http://<BROKER_HOST>:9450/peers          # expect 401

# on a client machine
agent-msg-bus --version                    # clients and broker are updated separately
curl -fsS http://127.0.0.1:9451/health     # shows which addresses it is relaying
agent-msg-bus peers
```

> The clients on a bus do not have to match the broker's version — the wire contract is frozen for
> exactly that reason — but `peers` will not tell you what anyone is running, so a version question
> has to be asked of each machine's own binary.

---

## 6. Backup and restore

The **only** state is `bus.db` and `tokens.json`. Code is in git.

Losing the host loses **message history and the tokens, not the system**: rebuild from this page,
regenerate tokens, redistribute them.

Message history is deliberately not precious — the bus carries handoffs, and anything that matters
is supposed to point at a committed artefact rather than live in a message body.

> ⚠️ If you do back up `bus.db`, it is **SQLite in WAL mode**. A plain file copy captures the main
> database without recent commits and **does not look corrupt — it looks like an older, plausible
> history.** Use the online `.backup()` API, or checkpoint first.

---

## 7. Upgrading the broker

`scripts/swap-broker.sh` swaps a new build into a running broker, on the broker's own host, and
keeps a way back. Carry the checksum from the build host (section 1) and pass it in:

```bash
sudo scripts/swap-broker.sh ./agent-msg-bus <sha256 from the build host>
```

It stops at the first step that fails:

1. **The build is the one you built, and it runs here.** The checksum is checked in the directory the
   binary will run from. `--version` doubles as the glibc check, so a build this host cannot load
   is refused while the old broker is still serving.
2. **No rollback name for this version is taken yet:** `<bin>.pre-<version>`,
   `<bin>.failed-<version>` and `<data>/backup-pre-<version>`. An earlier attempt left them, and a
   person should look before they are reused.
3. **The service stops, and all three database files are copied** while it is stopped, each copy
   hash-checked. A cold copy of `bus.db`, `-wal` and `-shm` together is consistent; `bus.db` alone is
   the plausible older history section 6 warns about. No `sqlite3` is needed.
4. **The old binary is renamed aside** and the new one takes its place. Then the service starts.
5. **`/health` must report the new version.** `systemctl is-active` is not enough: a unit can be
   active while its process has not bound the port yet, or has already died. If `/health` does not
   report the new version in time, the old binary goes back and is started again. Before that start,
   the unit's start limit is cleared (`reset-failed`). A unit with `Restart=` can exhaust that limit
   while a broken build crashes in a loop, and systemd then refuses the start that would bring the
   old build back.

| Exit | Meaning |
|---|---|
| `0` | Swapped, and `/health` reports the new version. |
| `1` | Refused before anything changed, or rolled back with the old build healthy again. |
| `2` | Rolled back, but `/health` does not answer. A person has to look. |

> ⚠️ **A rollback to a broker older than 0.4.37 holds timers for ever.** The `timers` table stays in
> the database, and an older broker neither fires nor lists it. Roll forward again and they fire at
> once, overdue ones included.

> ⚠️ **A rollback restores the binary, not the database.** The new build may already have written to
> it, and restoring the copy would drop whatever it accepted. On exit `2` the script prints the
> restore command instead. That command deletes `bus.db-wal` and `bus.db-shm` before copying the
> backup back, because a WAL left next to a restored `bus.db` is replayed into it.

Settings come from the environment and default to the layout in section 2: `AMB_BIN`, `AMB_DATA`,
`AMB_UNIT`, `AMB_HEALTH` (the `host:port` to ask), `AMB_WAIT` (seconds) and `SYSTEMCTL`. It needs
`bash`, `sha256sum` and `timeout`, and nothing else; `curl` is not required.

Relays drop their upstream socket while the broker restarts. They reconnect and re-subscribe their
addresses by themselves, so no client machine needs touching. Upgrade the broker before any client
that depends on a newer broker (see the 🔴 note in section 3).

The script's tests (`scripts/test-swap-broker.sh`) run under `cargo test` on Linux. They use fake
builds that answer `/health` and a fake `systemctl`, and cover every row of the exit table.

### The automated path

A timer on the broker's host can take a patch release unattended; the design, the decisions and the
exact call sequence are in [broker-auto-update.md](broker-auto-update.md). The pieces in this
repository, each safe to use by hand:

- `scripts/swap-broker.sh` takes optional settings, all off by default: `AMB_REHEARSE=1` (the new build,
  then the old build, on a copy of the database, before the real swap), `AMB_ASSERT_UNCHANGED=1` (the
  running command line and `systemctl cat` of the unit must not change), `AMB_SMOKE_CMD` (a command
  that proves the broker writes, run in the rehearsal, after the swap and after a rollback), `AMB_KEEP=n`
  (after a good swap keep the newest n backups and rollback binaries), `AMB_ENFORCE_WINDOW=1`. Its last
  line is always `AMB-RESULT status=... exit=...` for a program to read. On exit `2` it first keeps the
  database as it stands in `<data>/postswap-<version>/`.
- `scripts/broker-roundtrip.sh <machine>` sends, reads, acks and forgets between two test addresses
  through the client. `/health` answers on a broker that cannot write; this does not. Use it as the
  smoke command.
- `scripts/check-release.sh <repo> <tag> <allowed-signers> <installed-version>` says whether a tag may
  be taken: signed by an allowed key, annotated, on `main`, `Cargo.toml` equal, not moved, old enough
  (24 h for a patch, 72 h for a minor), and for a minor only if its signed message has the line
  `Broker-update: auto`.
- `scripts/run-window.sh start|swap` answers whether a run may begin or a swap may start, from settings
  (`AMB_WINDOW_*`). The defaults keep it out of 22:00-09:00.

A rollback is the binary alone. `tests/schema_additive.rs` and the `downgrade` job in CI keep that true:
the store's open path only adds, and the previous release's binary opens a database the current build
has written to.
