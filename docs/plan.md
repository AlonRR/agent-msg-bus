# agent-msg-bus — design, decisions and phasing

Push-delivery message bus for Claude Code sessions. Replaces an earlier file-based bus, `msgbus`. A
full rewrite, not a patch — the old code and scripts were explicitly treated as replaceable.

**Status: deployed and carrying real traffic.** Phases 0–7 complete: broker live on the broker host, relays
running as services on machine-a, the Linux server and machine-b, sessions self-register at startup, and messages have
been delivered across machines into idle sessions unprompted. **The durable queue is now proven
against a machine that leaves the bus** — see Phase 7.

**All nine phases resolved.** Phase 8 retired the old bus by deprecation rather than deletion — its
hooks are gone so nothing new joins it, but the code stays while two pre-cutover sessions are still
running on it. Phase 9 (Channels) is assessed and **deliberately not built**; see below.

---

## Decisions (settled — do not re-litigate)

| Decision | Choice | Why |
|---|---|---|
| Transport | **Purpose-built WebSocket broker**, frozen wire contract, swappable core | Monitor's `ws:` source consumes it with zero client install |
| Wake path | **Monitor `ws:` now, Channels MCP adapter later** | Monitor is stable and needs no launch flag; Channels is research preview |
| Autonomy | **Act immediately; surface consequential actions first** | |
| Scope | **machine-a + Linux server sessions + machine-b** | |
| WAN | **LAN-only v1**; durable queue covers machine-b while away | No VPN exists yet — see below |
| Broker language | **Rust** | Single binary, matches `onedrive-sync`, strongest guarantees for the concurrency this system has historically got wrong |
| Repo | **`alon/agent-msg-bus`** — its own repo, not inside `machine-a` or `homelab` | Spans three machines; it is not homelab-only infrastructure |
| Old stuck mail | **Leave exactly as-is** until Phase 8 | No running session gets interrupted; the backlog is dealt with at retirement |

**There is no WAN path into the lab today.** The lab's firewall plan lists the remote-access VPN as
*"Out of scope for this phase"*, and the firewall rollout itself is still an unchecked
checklist. machine-b therefore reaches the broker only on the LAN in v1; the durable queue means it
receives everything on reconnect rather than losing it. **Do not design as if a VPN exists.**

### Why NATS/MQTT were rejected despite being better messaging systems

Monitor's `ws` source is **receive-only** and reports binary frames as `[binary frame, N bytes]`.
NATS-over-WebSocket is **binary-only** (*"the server always sending in Binary and clients MUST send in
Binary too"*) and needs an `INFO → CONNECT → SUB` handshake. MQTT likewise needs a client handshake.
So neither can be consumed by Monitor directly — both would force an adapter process onto every
machine on day one, which is the thing the WebSocket choice buys out of.

This is why "reuse the existing MQTT container" was considered and dropped: reusing existing infrastructure
stops being the cheap option once it costs a client install everywhere.

**The escape hatch is the frozen wire contract, not the storage.** If hand-rolled durability
disappoints, the core can become NATS behind the same `/sub` `/send` `/register` `/ack` surface and
no client changes.

---

## Why the old bus is being replaced

Three defects, all confirmed with evidence on 5 Aug 2026:

1. **Delivery requires manually arming a watcher.** The intended safety net — `SessionStart` →
   `watchPaths` → `FileChanged` hook — never fires. `hook-session-start.ps1` registers a **glob**
   (`…/outbox/*.jsonl`); nothing in the docs says globs expand in `watchPaths`, and the bus sits
   outside every project root. Every failure mode is silent by construction, so it looked healthy
   from 31 Jul onward.
2. **No hook can make an idle session act.** `additionalContext` is passive — *"Claude reads the
   reminder on the next model request."* The entire file-watch approach was therefore capped at
   pre-loading a message, never at acting on one. This is why the rewrite changes mechanism rather
   than fixing the hook.
3. **Addresses die with sessions, silently.** `peers.json` holds three schema generations at once;
   one entry has no `procStart`, so liveness is PID-existence only — a false "live" waiting to happen
   on a box with ~25 stale `claude` processes. Mail to a dead address is orphaned while the sender
   sees success.

**Evidence: 5 messages sat undelivered**, oldest 3 Aug, two of them to sessions that were still
running. One was titled *"UPDATE YOURSELF: … restart your watcher and re-register"* — undelivered by
defect 1.

---

## Phase 0 — verify the premise. This gated everything.

**One unverified assumption underpinned the whole plan:** that a Monitor `ws:` event wakes a
*genuinely idle* session — one sitting at the prompt with no turn running — rather than only landing
mid-turn. That is the same class of assumption that broke the old system, so it was tested before any
code was written.

Probe: [`tools/phase0_ws.py`](../tools/phase0_ws.py), a stdlib-only WebSocket server on
`127.0.0.1:9444` pushing text frames at +60 s / +180 s / +330 s after connect, then holding the socket
open for an hour. No dependencies deliberately — an install step is a second thing that can fail and
would muddy a negative result.

### Results (5 Aug 2026)

| Question | Result |
|---|---|
| Does Monitor perform a real WS handshake? | ✅ **Yes.** `CONNECT` + `HANDSHAKE OK` within seconds of arming |
| Does the query string survive? | ✅ **Yes** — server saw `GET /sub?addr=machine-a/homelab.probe&token=phase0test`. Confirms the auth design, since the `ws` schema has no headers field |
| Does a frame wake a genuinely **idle** session? | ✅ **YES.** Frame 1 at 15:16:21 (+60 s). The session had ended its turn and was waiting on the user; the frame re-invoked it unprompted, payload intact, no human input |
| Does a **second** frame on the same socket wake it again? | ✅ **YES.** Frame 2 at 15:18:21 (+180 s), same connection. The subscription is not one-shot |
| Does `persistent: true` outlive the old 1 h cap? | ✅ **YES.** Connected 15:15:21, still live at 16:20:51 — **65 min 30 s**, including **60 minutes of total silence** (15:20:51 → 16:20:51, no frames, no pings). It ended only because the probe's own `sleep(3600)` expired. ⚠️ **No longer true, measured 15 Sep 2026:** Monitor now expires a `persistent: true` watch after exactly 30 minutes and kills its command, and the broker lists the address offline until the session re-arms — see requirement 1 below |
| Is a dropped subscription visible or silent? | ✅ **Visible.** Monitor surfaced `[WebSocket closed: 1006 Connection ended]` as an event — the session is *told* it went deaf |
| Does the socket survive the machine sleeping? | ⚠️ **No — but the system recovers unaided.** Measured 10–11 Sep 2026 on a laptop across **four** sleep/resume cycles in one night: the socket dies without a clean close, and both the relay process and the `watch` process survive and reconnect. Nothing was lost; the mailbox ended at 0 pending. What is **not** settled is whether the subscription is dead for the whole sleep or only across the resume boundary — see Known limitations |

**The premise holds.** A WebSocket frame from an external process starts a turn in a session sitting
idle at the prompt — exactly what no hook could do when this was measured, and exactly what the old
bus needed.

*Narrowed, 14 Sep 2026 — not overturned.* A `SessionStart` hook registered with `asyncRewake: true`
that exits 2 now also starts a turn in an idle session: reported measured on startup and resume, and
observed first-hand on resume. That covers the moment a session **starts**, which is exactly when a
subscription is missing, so it can re-arm the inbox unattended. It does not cover an **event arriving
mid-session** — no hook fires for that — so the frame remains the only thing that delivers a message
into a session that is already running.
`Monitor({ws:…, persistent:true})` is a real subscription: no polling, no arming per message, no 5 s
latency floor.

The repeat-delivery result shapes the broker: **one long-lived socket per session carries many
messages**, so the broker holds a connection rather than re-establishing one per delivery.

**Scope of the evidence:** this ran on `127.0.0.1`. It proves the mechanism and its duration, not its
behaviour across the LAN through a firewall, and not across a suspend/resume. Both are Phase 2 checks.

### Three requirements Phase 0 handed to the design

1. **The client must re-arm on close.** `persistent: true` ends when the socket ends. The close is
   surfaced as an event, so it is actionable — but something must act on it, or the session is
   silently deaf from then on. That is the old bus's defining failure mode and it must not be
   recreated. Re-arming belongs in the skill, with a `Stop` hook as backstop.
   *Now on a timer too, measured 15 Sep 2026.* Monitor expires even a healthy `persistent: true`
   watch after exactly 30 minutes and kills its command, so re-arming is no longer only a response to
   a close: it is a standing half-hourly duty, prompted by Monitor's own expiry notice. That notice
   starts a turn, so a session that acts on it stays reachable; the SessionStart banner says so from
   0.4.16. Mail sent in the gap queues and replays, so the cost is latency and a turn, not loss.
2. **The broker must close cleanly.** The probe just exited, producing `1006` (abnormal, no close
   handshake). A real broker sends `1001 going away` on shutdown so a client can distinguish an
   orderly restart from a network fault.
3. **Keepalives are prudent but not proven necessary.** 60 minutes of silence did not kill a loopback
   socket. A LAN path through the lab's firewall may reap idle connections where loopback does not, so the
   broker should ping — but that is a precaution against an untested path, **not** a fix for an
   observed failure. Do not let the code comment claim otherwise.

---

## ✅ Phase 2 blocker — RESOLVED by the loopback relay (5 Aug 2026)

Fixed by `agent-msg-bus relay`. Verified end-to-end: a message sent to the broker host across the LAN was
pushed down the relay's upstream socket, re-served on `127.0.0.1:9451`, and woke this session
through Monitor.

```
20260805T180057450-000000000   lab-server/server.peer -> machine-a/homelab.build   delivered, unprompted
```

Two design properties confirmed live rather than assumed:

- **Lazy upstream works.** With the relay running but no Monitor attached, the broker reported the
  address `offline`; it flipped to `live` the moment Monitor subscribed. So "no local subscriber"
  really does mean "queue it", which is what makes the offline story honest.
- **The relay absorbs reconnection**, retiring Phase 0's requirement 1. The *local* socket survives
  upstream outages, so Monitor never sees a close and never needs re-arming.

The original diagnosis is kept below, because the constraint itself has not gone away — anything
future that points Monitor at a LAN address will hit it again.

---

## ⛔ The blocker itself — Monitor cannot reach a private IP (found 5 Aug 2026)

**Monitor's `ws:` source refuses to connect to any RFC1918 / link-local / cloud-metadata address.**
Both attempts were rejected by Monitor itself, before any network traffic:

```
ws://<broker-ip>:9450   -> "Monitor cannot open a WebSocket to <broker-ip>: the address is in
                              a private, link-local, or cloud-metadata range."
wss://msgbus.example.internal    -> "msgbus.example.internal resolves to <proxy-ip>, which is in a private,
                              link-local, or cloud-metadata range"
```

⚠️ **Every address and host on this page is a placeholder.** `<broker-ip>`, `<proxy-ip>` and the
other `<…-ip>` names stand for private LAN addresses; `*.example.internal` is a reserved example zone;
`machine-a`, `machine-b`, "the broker host" and "the Linux server" are roles, not machines. The
addresses are *named* rather than numbered on purpose. The guard being demonstrated refuses an
address **because it is in a private range**, so an RFC 5737 documentation address (`192.0.2.x`,
which is not private) would make the quoted refusals false — and any number from a private range
cannot be told apart from a real one. A name can be neither.

This is a **client-side SSRF guard**, not a network, firewall, TLS or CA problem:

- HTTP from machine-a to `<broker-ip>:9450` works (`register`, `peers` both fine over the LAN).
- `https://msgbus.example.internal/health` returns `200` from machine-a — Caddy's internal CA *is* trusted here.
- Loopback is allowed: Phase 0 and the local broker both ran on `127.0.0.1` without complaint.

**Consequence: a session cannot subscribe directly to a central broker.** The broker deployment is
sound and verified, but no session on machine-a, machine-b or the Linux server can hold a subscription to it as built.

Phase 0 could not have caught this — it ran on loopback by construction. The plan said so explicitly
(*"this ran on 127.0.0.1 … not its behaviour across the LAN — that is a Phase 2 check"*), and the
Phase 2 check is what found it.

### Options

| Option | Shape | Cost |
|---|---|---|
| **Loopback relay** (recommended) | `agent-msg-bus relay` runs per machine, holds the LAN connection to the broker, re-serves on `127.0.0.1`. Monitor connects to loopback, which is permitted | ~1 phase of work; one supervised process per machine; owns reconnect logic, which requirement 1 needed anyway |
| **SSH tunnel** | `ssh -N -L 9450:127.0.0.1:9450 lab-server`, Monitor hits loopback | No new code, but a tunnel to supervise per machine, with no reconnect or backoff of its own |
| **Channels** | The MCP server is an ordinary local subprocess with no SSRF guard, so it can reach the LAN directly | Removes the blocker *and* the arming step, but is research preview, needs a launch flag on every session, and Node/Bun everywhere |

The relay and Channels are not exclusive: the relay is the near-term fix, and Channels later removes
both the relay and the arming step. Either way **the broker, the wire contract and the store are
unaffected** — this is a last-hop problem, which is exactly what freezing the wire contract was meant
to contain.

---

## Architecture

```
    machine-a session         machine-b session       server claude-remote-control@<repo>
         │                     │                            │
         └──── Monitor ws ─────┴────────────────────────────┘
                    ws://<host>:PORT/sub?addr=…&token=…
                                  │
                          ┌───────▼────────┐
                          │ agent-msg-bus  │   the broker host
                          │  SQLite store  │   messages · cursors · registry
                          └───────▲────────┘
                                  │  POST /send  /register  /ack
         ┌────────────────────────┼────────────────────────┐
    agent-msg-bus CLI     SessionStart hook        Channels adapter (Phase 9)
```

The broker host's name and its reverse-proxy vhost are a Phase 2 decision, deliberately not fixed
here.

### Wire contract — FROZEN. This is the stable interface.

| Endpoint | Purpose |
|---|---|
| `POST /register` | `{addr, session_id, machine, repo, cwd, pid}` → claims an address |
| `GET /sub?addr=…&token=…` | WebSocket. Server pushes JSON **text** frames. Replays unacked backlog on connect |
| `GET /sub?addr=…&member_of=<repo addr>` | added in 0.4.44: the socket also reads that repo mailbox: its mail is pushed, its backlog replayed after the socket's own, and frames carry `mailbox`; an ack on it sends `{frame: "cursor", mailbox, up_to}` to the other members (design: `docs/session-mailboxes.md`) |
| `POST /send` | `{to, subject, body, kind, reply_to}` → `{id}` |
| `POST /ack` | `{addr, up_to_id}` |
| `GET /peers` | live + known addresses |
| `GET /pending/sub?machine=…&kinds=…` | added in 0.4.35: WebSocket, one text frame per new message of those kinds and registered address reached on the machine, `{address, id, kind, ts}`; no replay; claims no address and consumes nothing |
| `POST /timer` | added in 0.4.37: `{from, to, kind, subject, body, reply_to, at \| in_secs}` → `{id, due}`; holds the message until `due`, then delivers it as `/send` would. `at` is RFC 3339 with its zone; `in_secs` counts on the broker's clock. A timer to its own sender had to be kind `timer` until self-delivery (`/health` `self_delivery`) |
| `GET /timers?addr=…` | added in 0.4.37: `{addr, timers: [{id, due, set_at, from, to, kind, subject, body, reply_to}]}`, the timers `addr` set or is held for; read-only |
| `POST /timer/cancel` | added in 0.4.37: `{addr, id}`; only the address that set it; 404 when it is not held |
| `GET /pending?machine=…&kinds=…` | added in 0.4.35: one machine's addresses with unread mail of those kinds, `{schema, machine, kinds, addresses: [{address, session_id, cwd, registered_at, pending, kinds, oldest_ts, newest_id, subscribed}]}`; read-only |

**One message per text frame.** Monitor turns each *frame* into one notification, so batching several
messages into one frame would collapse them into a single event.

```json
{"id":"…","ts":"…","from":"machine-a/homelab.loop","to":"machine-a/machine-a.fixes",
 "kind":"fyi|request|blocking","subject":"…","body":"…","reply_to":""}
```

**Auth rides in the query string** because Monitor's `ws` schema is `{url, protocols}` with **no
headers field** — verified, not assumed. Per-machine token, mode-600 local config, never committed.
Query-string tokens get logged by proxies: acceptable on a LAN-only service, and a specific reason not
to expose this over WAN without revisiting it.

### Addressing and liveness — the real fix for defect 3

Address shape stays `<machine>/<repo>.<role>`; the reserved-generic-names rule from the old bus was
sound and carries over. What changes:

- **The registry lives in the broker, not a synced file.** No `peers.json`, no schema drift, no
  OneDrive fighting over one file, no `msgbus-whoami.d`.
- **Liveness is WebSocket connection state.** A socket is open or it is not. No PID guessing, no
  `procStart` heuristics, no false "live".
- **An address outlives its session.** Mail to a disconnected address queues; whoever next claims the
  address drains it. That is the orphaned-mail fix.

### Durability

Cursor-based: a message is stored once with its `to` pattern, each address keeps a cursor, pending =
matching messages with `id > cursor`. **The recipient acks; the broker never assumes delivery** — the
peek→emit→confirm lesson from the old bus, moved server-side where it is transactional and testable.

The broker is the **only writer**, which removes the entire class of cross-process append races the
old file design had to defend against.

### Autonomy contract

`kind` is sender-declared: `fyi` (fold in, act if read-only/local), `request` (do it if within this
session's remit), `blocking` (reply with status even if the answer is "not yet").

**The invariant that actually enforces safety:** `kind` comes from another agent and is only as
trustworthy as the sender, so **no value of `kind` authorises a consequential action**. Writes outside
the repo, infra changes, deletions, pushes, and anything that spends money get surfaced to the human
first regardless of what the sender claimed. Every delivered message is labelled as another agent's
words, never the user's.

---

## Phases — each is one commit, leaves the tree coherent, and is independently useful

| # | Phase | Done when | Status |
|---|---|---|---|
| 0 | Verify Monitor wakes an idle session | Result recorded above | ✅ passed |
| 1a | Repo skeleton, `.gitattributes`, README, pushed | Builds | ✅ `34788d8` |
| 1b | Store: messages, cursors, registry | 12 tests green | ✅ `3bf996e` |
| 1c | HTTP `/register` `/send` `/ack` `/peers` | Tests green | ✅ `07c05cb` |
| 1d | WebSocket `/sub` + replay on reconnect | Tests green | ✅ `07c05cb` |
| 1e | Token auth | Tests green | ✅ `07c05cb` |
| 2 | Deploy the broker to its host | Service live, firewall, reverse-proxy vhost, hypervisor notes, homelab docs | ✅ live on the broker host |
| 2b | Loopback relay (**unplanned** — forced by the private-IP guard) | Cross-host delivery verified | ✅ `43c367d`, made per-machine in `4719337` |
| 3 | Client CLI: `send` / `peers` / `ack` / `forget` / `whoami` | Works on Windows **and** Linux | ✅ both — 24 tests green on each |
| 4 | `SessionStart` hook: register + tell the session its address | New session self-registers with no human step | ✅ `4719337`, in the binary rather than per-OS scripts |
| 5 | machine-a cutover, both buses in parallel | Round-trip between two real machine-a sessions | ✅ relay is a Scheduled Task; a session is live on the bus |
| 6 | Linux server Remote Control sessions | Round-trip machine-a ↔ the server | ✅ a message from the server woke a machine-a session |
| 7 | machine-b, including the offline-queue test | Message sent while machine-b is off arrives on reconnect | ✅ **passed** — 2 messages queued while offline, both replayed in order on reconnect, none lost |
| 8 | Retire old msgbus | Hooks removed, skill deprecated, data archived | ✅ **deprecated, not deleted** — see below |
| 9 | Channels adapter | Delivery with no arming step | ⏸️ **superseded by Phase 10** — see below |
| 10 | Delivery without Monitor: the bus keeps the record, built-in session messaging wakes | An idle session costs nothing and still gets its mail | ✅ **show-only, by decision** — the [`claude-code-mod/`](../claude-code-mod/README.md) mod shows waiting mail to the person at no model cost, released with 0.4.27 and in use since 15 Oct 2026. Waking a session was decided against (14 Oct); see *Revisited 14 Oct 2026* below |

Phases 1–4 build nothing user-visible on their own. That is deliberate: each increment is small enough
that a killed session costs one step, per the standing session-limits policy.

### Phase 7 — machine-b: done on 5 Aug 2026, and what it cost

`machine-b` is **not reachable over SSH from machine-a**; the `claude-config-sync` skill says so outright
(*"run the command on that machine"*), so this had to be run on the machine itself.

**Correction to the DNS claim previously recorded here — now measured from machine-a too, and the
original claim was simply wrong.**

This section used to say `ping machine-b` succeeds because the name resolves through wildcard DNS to
the reverse proxy (`<proxy-ip>`). The machine-b session flagged that as too broad; measuring from machine-a shows it
was worse than that — it was a misreading.

Measured from machine-a:

```
nslookup machine-b                    -> *** can't find machine-b: Non-existent domain
nslookup nonsense-xyz123          -> *** Non-existent domain          (bare names: NXDOMAIN)
nslookup nonsense-xyz123.example.internal -> <proxy-ip>                   (wildcard is *.example.internal only)
ping machine-b                        -> <machine-b-ip>   <- machine-b ITSELF, not Caddy
```

**Where the error came from:** `nslookup` prints the *resolver's* `Server:`/`Address:` before the
answer. `<proxy-ip>` was the DNS server (the reverse proxy) being quoted back, not the result for
`machine-b`. The bare name never resolved via DNS at all — `ping` found machine-b over NetBIOS/LLMNR, and
`<machine-b-ip>` is genuinely machine-b.

So, corrected:

- The wildcard trap is **real but scoped to `*.example.internal`**, exactly as the machine-b session said. It is
  the same trap that catches SSH aliases on that network.
- **machine-b is network-reachable** from machine-a. The ping was honest.
- The reason it cannot be onboarded remotely is **not DNS — it has no SSH server**:
  `Test-NetConnection <machine-b-ip> -Port 22` → `False`, and `ssh machine-b` times out. That is what the
  `claude-config-sync` skill means by "not reachable over SSH".

The conclusion (run the bootstrap on that machine) never changed; the stated reason was wrong, and a
wrong reason is worth correcting because it sends the next person to fix DNS, or to distrust pings in
general, when neither is the problem.

Phase 7 is one command, run **on machine-b**, with that machine's own token:

```powershell
# get machine-b's token from the broker host:
ssh <broker-host> 'cat /etc/agent-msg-bus/tokens.json'

# then, on machine-b, from a clone of this repo after `cargo build --release`:
.\scripts\bootstrap-client.ps1 -Machine machine-b -Token <machine-b's token> -BrokerUrl http://<broker-ip>:9450
```

Build and tests on machine-b: `cargo build --release` clean, **24 tests green** (12 store + 8 integration
+ 4 relay), matching machine-a and the Linux server.

#### ✅ The offline-queue test — PASSED

The one property this design had never been tested against a machine that genuinely leaves.

| Step | What was done | Result |
|---|---|---|
| a | Marker A sent while relay up | ✅ pushed within ~1 s, woke an idle session unprompted; acked so it could not be confused with a replay |
| b | Relay stopped, machine-b off the bus | ✅ broker flipped every machine-b address to `offline`; Monitor surfaced `[WebSocket closed: 1006 Connection ended]` |
| c | **Two** messages sent while offline | ✅ broker held them — `machine-b/agent-msg-bus.1956ec12  offline  2 pending` |
| d | Relay restarted, subscription re-armed | ✅ **both replayed, oldest-first, payloads intact**; ack advanced the cursor to `0 pending` |

Two were sent rather than one deliberately: one message cannot distinguish "the queue works" from
"the queue keeps only the newest". Both arrived, in order.

**Scope of the evidence — read this before citing the result.** The offline window was created by
stopping the relay process, not by suspending the machine. From the broker's side that is a true
offline window (socket closed, address `offline`, mail queued), which is what the durable queue
claims to handle. It is **not** a suspend/resume test: the laptop never slept and the NIC never went
down. Suspend/resume was therefore **not** tested here — it was tested later, on 10–11 Sep 2026,
across four real sleep cycles; see Known limitations for what that settled and the one question it
left open.

#### ⚠️ `Stop-ScheduledTask` did NOT stop the relay before `fc5b2af` — it produced a false pass

**Superseded by `fc5b2af`, kept because the failure it caused is instructive.** Against the
fire-and-forget shim, the obvious way to run step (b) —
`Stop-ScheduledTask -TaskName 'agent-msg-bus relay'` — did nothing to the relay. Measured on machine-b:

```
relay pid before : 14988
task state after : Ready
relay pid after  : 14988      <- same process, still alive
relay /health    : still 200, still subscribed
```

Cause: `bootstrap-client.ps1` registered `wscript.exe` against `relay-hidden.vbs` calling
`WScript.Shell.Run(..., 0, False)` — fire-and-forget. `wscript.exe` exited the instant it spawned the
relay, so the task had already completed and owned no child to kill.

This mattered more than a papercut: anyone running the offline test that way sends a message, watches
it arrive, and concludes the queue works — **while the machine was never offline at all**. A false
pass on the exact property Phase 7 exists to prove. The Phase 7 run above therefore used
`Stop-Process -Name agent-msg-bus`, which is what made the offline window real.

`fc5b2af` changes the shim to `Run(..., 0, True)` + `WScript.Quit rc`, so `wscript.exe` now stays
alive as the relay's parent for the task's lifetime. **`Stop-ScheduledTask` should therefore be
effective from `fc5b2af` onward — but that has not been re-measured on machine-b**, which was still
running the old shim when this was written. Do not treat it as verified until someone stops the task
and confirms the pid is gone. Until then `Stop-Process -Name agent-msg-bus` remains the lever known
to work.

#### Other findings worth not rediscovering

- **A running relay is not a reachable address.** After restart, `/health` reported `"subscribed":[]`
  and the broker still showed `offline / 2 pending` until Monitor re-attached. The lazy upstream
  (`relay.rs`) is working as designed, but "the relay is up" is not the same as "this machine is
  receiving" — do not use process liveness as the health signal. `agent-msg-bus peers` is the honest one.
- **Monitor must be re-armed after a relay restart.** Killing the relay kills the local socket, so
  `persistent: true` ends — exactly Phase 0's requirement 1. The close *is* surfaced (`1006`), so it
  is actionable, but a human or the skill has to act on it. The relay absorbs *upstream* outages, not
  its own death.
- **Rapid replay can coalesce into one notification.** MARKER-B and MARKER-C arrived as two separate
  frames (the wire contract's one-message-per-frame rule held) but landed in a single Monitor
  notification, because Monitor batches events within ~200 ms. Both were intact and individually
  parseable, so nothing was lost — but a session that counts *notifications* rather than parsing
  frames would undercount a burst.
- **`bootstrap-client.ps1` writes `settings.json` with a UTF-8 BOM** under Windows PowerShell 5.1,
  where `Set-Content -Encoding UTF8` emits one. Confirmed by attribution: the pre-bootstrap backup has
  no BOM, the post-run file does (`EF BB BF`). Claude Code tolerated it — the hook fired and other
  sessions on machine-b registered normally — so this is a latent wart, not a live break. Worth switching
  to `utf8NoBOM` / `[IO.File]::WriteAllText` before a stricter parser meets it.
- **Onboarding needs two things the bootstrap does not cover:** a `Host git-remote` block in
  `~/.ssh/config` (machine-b had none — `git-remote` did not resolve, and Gitea is on its own host at
  `<gitea-ip>`), and a per-machine SSH key registered with Gitea. Neither is in any script; both
  cost time on this machine. The next machine onboarded will hit both.

---

## Tests — port the invariants, not the code

The old `test-msgbus.ps1` / `test-identity.ps1` encode invariants learned from real bugs that a
single-writer smoke test passes happily without. Each is re-expressed against the new system, **written
failing first**.

Done in 1b (12 green):

- N concurrent senders → N messages, 0 lost *(the `FileShare.ReadWrite` write-loss bug: 40 writers all reported success and produced 35 lines)*
- Unacked messages replay; reading never consumes *(the at-most-once bug that ate a real reply)*
- Ack never moves the cursor backwards
- A sender never receives its own broadcast
- A brand-new address gets no history; a *returning* address keeps its cursor
- Wildcard and exact addressing
- Pending is ordered oldest-first

Still to cover in later phases:

- Disconnect mid-delivery → unacked messages replay on reconnect (1d)
- Bad or missing token → rejected, and the rejection is **visible, not silent** (1e)
- A relay whose upstream is unreachable **announces it** rather than going quietly deaf (2b — implemented, not yet covered by a test)
- Claiming an address already held by a live socket → refused unless forced (1e)
- Two sessions in one repo never share a mailbox or cursor *(the machine-wide whoami bug)* (3/4)
- An address survives the session changing directory (3/4)
- A malformed stored row doesn't break delivery for anything else

### Phase 8 — deprecated rather than deleted, and why

The old file bus is **not gone**. Two sessions started before the cutover are still running on it,
and one of them sent on it on 5 Aug. Deleting the code would have stranded a live session mid-work,
which is a worse outcome than a tidy tree.

What was actually removed is its reach into new work:

- **Both hooks gone** from `~/.claude/settings.json` (`SessionStart` and the dead `FileChanged`), so
  no new session joins that bus.
- **The skill's `description` now leads with DEPRECATED** and names the replacement commands. That
  field is the one that matters — it is what makes a session reach for a skill in the first place.
- **Data archived** to `E:\_archive\msgbus-data-20260805\`, copied rather than moved, because the
  live session still needs it.
- **Undelivered mail was forwarded** onto this bus first, so nothing was abandoned.

Delete the directory once no pre-cutover session remains — and remove the junction with `rmdir`,
**never** a recursive delete, which would take the target with it.

### Phase 9 — Channels, and why it is not worth doing yet

Channels would remove the one remaining manual step: arming the Monitor subscription. That is the
entire benefit, and it is now small, because the `SessionStart` hook already hands the session the
exact `Monitor({ws:…})` call to paste.

The costs have not moved:

- **A launch flag on every session.** `--dangerously-load-development-channels server:msgbus` must
  be passed at launch. There is no `settings.json` equivalent, so this changes how sessions are
  started on all three machines — trivial for the Linux server's systemd unit, friction everywhere a human
  types `claude`.
- **Node or Bun on every machine**, plus an MCP server process per machine, alongside the relay that
  already exists and works.
- **A research-preview contract.** The docs say the flag syntax and protocol "may change based on
  feedback", and this would sit under every session's message delivery.

Revisit when Channels leaves research preview, or if arming turns out to be a real friction point in
practice rather than in principle. The relay already delivers into idle sessions, which was the hard
part.

**Revisited 15 Sep 2026 — still no, and now for a different reason.** Arming *did* become a real cost:
Monitor now expires every watch after 30 minutes (Phase 0 results, and requirement 1 below them), and each
expiry notice is a paid turn. But the costs above have not moved either (relayed from the current
docs and the 2.1.272 binary): Channels is still a research preview, still needs a launch flag
(`--channels`, or the development flag with its warning dialog), can be switched off by managed
settings (`channelsEnabled`, `allowedChannelPlugins`) and a server-side gate, and still needs a server
process per machine. Meanwhile Claude Code grew **built-in cross-session messaging**, which wakes an
idle session with no flag and no extra process. Phase 10 builds on that instead.

### Phase 10 — delivery without Monitor: the bus keeps the record, built-in messaging wakes

**Status: design for review, 15 Sep 2026. Nothing below is built.** Until it ships, the standing
decision holds: **sessions do not arm or re-arm the inbox Monitor.** Mail is not lost meanwhile; it
queues and `agent-msg-bus read <addr>` shows it.

#### Why this is needed

Monitor now ends every watch after 30 minutes (measured 15 Sep 2026; see requirement 1 under Phase 0). The
expiry notice starts a turn. A session that re-arms on each notice stays reachable for about 48 paid
turns a day **with no mail at all**, and one that doesn't re-arm goes deaf half an hour after it
starts. Neither is acceptable, and there is no setting that restores the old behaviour.

#### What was measured about built-in session messaging (15 Sep 2026)

Claude Code's `SendMessage` / `ListAgents` tools address other sessions on the same account, across
machines through Remote Control. Four tests:

| Test | Result | Label |
|---|---|---|
| Send to an **idle** Remote Control session on machine-a, sent 12:06:54Z | Recipient took its first action at 12:07:10Z, about 16 s later, and says the message **started a turn** with nothing armed. Its reply started a turn in the sender, which had no Monitor either | sent time measured; recipient's times relayed by it |
| Send to a session on machine-b while that machine was **offline, session still listed** | The harness answered *"delivery is queued until that machine reconnects"*. The session came back about 19 minutes later and got the message at the start of its first turn, 12:26:05Z | reply text measured; delivery relayed by the recipient |
| Send to a session the user **stopped with Ctrl+C** | It vanished from `ListAgents`. Sends by name and by its old ref both failed: *"No agent named … is reachable"* | measured |
| Send to a session whose **terminal was closed** (after restarting it) | Same: removed from the directory, send refused, 12:36:46Z. The restart had brought it back under the same ref | measured |
| **16 Sep, V1:** a peer made a **fresh** send (not a reply) to this session, addressed by its `ListAgents` **name** | Arrived 07:56:00.799Z and **started the turn** in a session idle since the previous afternoon, with nothing armed. First tool call 07:56:41Z | measured |

So built-in messaging **wakes live sessions and holds mail across a disconnect**, but a session that
was **deliberately ended has no mailbox**. The sender is told, and the message is gone unless it was
also stored elsewhere. The bus has exactly the opposite shape: a durable mailbox per address that
outlives any session, and no way to wake an idle one without a paid watch. **Each covers the other's
gap.**

#### The design in one sentence

**Every message goes on the bus exactly as today; if the recipient has a live session, the sender
also sends it a short built-in-messaging nudge that wakes it.**

Why not split the traffic ("built-in for live sessions, bus for ended ones"): that stores mail in two
places and makes correctness depend on the sender guessing, at send time, whether the recipient is
still alive. That state flipped twice within minutes in the tests above. A message delivered only
natively has no ack, no history and no `read`, and a session that dies before acting on it loses it,
which is the failure this project exists to prevent. With the bus as the only record, a failed or
refused nudge costs a delay, never a message.

#### Send

1. `agent-msg-bus send <to> …` stores the message exactly as today and gets its id.
2. The broker's `/send` response gains an additive field listing the **registered addresses that
   match `<to>`, each with its session's registered wake name if one is on record**. A wildcard send
   lists several.
3. `send` prints, for each recipient it holds a wake hint for, the exact nudge for the sending
   session to make. A hint for another machine is re-checked against `ListAgents` before it is used,
   because a stored name ages; a hint for this machine is re-read from the live-session directory:

   ```
   wake: SendMessage({to: "<session name> [ref]", message: "agent-msg-bus <msg id> from <sender>: <subject> — run: agent-msg-bus inbox <addr>"})
   ```

4. The sending session makes that call. **If it answers "not reachable", nothing more is needed**: the
   session has ended, the mail is on the bus, and the recipient's next session start shows it.

The CLI cannot send the nudge itself. Built-in messaging is a model tool; reaching it from a process
would mean driving undocumented internals such as the messaging socket in the session's environment,
which is routing around a harness control and would break silently on an update. So the sender's
session makes the call, the same way it once pasted the Monitor line.

#### Receive

- **A live session woken by a nudge** runs `agent-msg-bus inbox <addr>` (new: unread mail, without
  moving the cursor), acts, and `ack`s, the same contract as a watch frame. The nudge arrives wrapped
  as another session's words, and **the autonomy contract is unchanged**: nothing in it authorises a
  consequential action.
- **At session start** the `SessionStart` hook already registers the address. It additionally:
  - registers this session's **wake name**, read from the machine's own live-session directory, so
    the session itself need not act (next section);
  - asks the broker for unread mail and puts a **bounded summary** into the banner: the unread count,
    the newest *N* as `id · from · kind · subject`, and the `inbox` / `ack` commands. No bodies, or
    bodies only under a byte cap.

  The banner is read on the session's first turn and **starts no turn of its own**. This is how a
  session that was ended gets its mail: when it is next started, not before.
- **Optional, a `UserPromptSubmit` hook** could add the same summary mid-session when unread mail is
  waiting, at no turn cost. It needs a per-session marker so it doesn't repeat the same headers on
  every prompt, and it adds a broker round trip to every prompt. **Recommend deferring** until the
  rest has run for a while.

#### Where the wake address comes from — corrected 16 Sep 2026

An earlier draft of this phase had the hook register `CLAUDE_CODE_BRIDGE_SESSION_ID`, which every
session carries in its environment, and had senders address that. **The V1 test showed the `from`
value is not an identity**: the same peer session reached this one as a `bridge:` address on 15 Sep
and as a local pipe on 16 Sep (both measured). Which form arrives depends on the route taken, so a
recipient cannot treat it as a name, and a sender cannot construct it.

⚠️ **One correction to that correction, measured later the same day.** The bridge id *itself* is
stable: a peer session restarted under a new process kept its `sessionId`, its name **and** its
bridge id, changing only the pid, the socket path and the CLI version. So the id does not rot the way
the first draft of this paragraph claimed. It is kept in the hint as a secondary identifier — but the
address this design sends to is the **name**, because that is what `SendMessage` documents as the
address and what a fresh send actually resolved by (measured), whereas a fresh send to a `bridge:`
form is still unverified (V1b).

The stable address is the one a sender actually types: the session's `ListAgents` **name**, plus its
`[ref]` when the name is ambiguous. `SendMessage`'s description says so outright — *"the name IS the
address; there is no separate address syntax"* (documented) — and a fresh send by name woke this
session with nothing armed (measured, table above).

**Correction 2, same day: registering the name at session start does not work either.** Acting on the
banner costs a turn, and a session that is reopened and then left alone never takes one — which is
exactly the session a wake exists for. Seven sessions reopened at logon on machine-a sat idle for
hours on 15 Sep and took no turn until something woke them (relayed by that machine's session; it is
the finding the now-disabled wake hook came from). **A mechanism that only reaches sessions which
have already acted is not a delivery mechanism.**

Two facts settle where the name comes from instead:

- **The hook cannot learn it from its own environment.** No `CLAUDE_*` variable carries it (measured,
  this session's full environment), and the session's command line is
  `claude.exe --dangerously-skip-permissions --resume`, so a `--name` given at launch does not
  survive a resume (measured).
- **The machine already keeps a live-session directory.** Every live session on this machine has a
  file in the CLI's own state directory carrying its `sessionId`, `cwd`, `name`, `nameSource`,
  `status` (`idle` / `busy`), `updatedAt`, `kind`, version and messaging identifiers. Nine files on
  16 Sep: one per live local session, and none for any session the directory listed as offline
  (measured). The `SessionStart` hook payload already carries `session_id`, so a hook finds its own
  row without depending on an environment variable at all.

So **nothing requires the recipient to have acted**:

| Recipient | How its name is found | Cost to the recipient |
|---|---|---|
| Same machine | read the live-session directory: match the `sessionId` the registry already records, take `name`, and `status` even says whether it is idle. `cwd` is the cross-check, not the key | none, ever |
| Another machine | the registry hint, written by that machine's hook at its last session start, re-checked against `ListAgents` when the sender is about to wake it | none, ever |

⚠️ **That directory is undocumented harness state: treat it as a hint, not a contract.** Read it
read-only, never write it, and fall back to bus-only delivery the moment a file is missing or its
shape is not what this expects — the same discipline as `version_advice`. This is not the same thing
as driving the messaging socket: reading a local file to learn one's own name takes nothing over,
whereas sending through the harness's private socket would.

- **Names are neither unique nor stable.** One listing on 16 Sep had three sessions called `Tools`
  and two called `Code` (measured), so the `[ref]` is stored alongside. A name is also a conversation
  title that can be regenerated (relayed) — the second reason the stored hint is re-checked at send
  time rather than trusted.
- **Two live sessions in one repo** produce two rows with the same `cwd`; they already hold different
  bus addresses (the fallback), so match on the `sessionId` the registration recorded.
- **No name found means no wake, never no delivery.** The mail is on the bus and the banner shows it
  at that session's next start.
- **A row can outlive its session.** One killed abruptly still had a row 60 seconds later, and only
  a clean exit removed it within seconds (relayed by machine-a, 16 Sep). So a row on its own is not
  evidence of a live session: check that its `pid` is alive **and** that the process's start time
  matches the `procStart` the row recorded, or pid reuse will point a wake at a stranger.
- **Rows are keyed by pid, and the pid changes on every restart**, while the `sessionId`, the name
  and the bridge id do not (measured 16 Sep, one session restarted). Match on `sessionId` — never on
  pid, socket path or file name, all three of which move.
- **Filter on `entrypoint`.** `cli` is a real terminal session. `sdk-cli` is a Remote Control child
  or a `-p` run, whose name is derived from the folder rather than chosen (measured here; `-p`
  relayed) — those are short-lived and their names collide, so they are not wake targets by default.
- ⛔ **Never read the sibling key files.** Each session also has a file holding its peer auth token.
  The wake path needs the session row and nothing else; that token is not ours to read, copy or log.

This reintroduces pid checking, which *"Addressing and liveness"* above deliberately removed — so be
exact about what it decides. Liveness for **delivery** is still the socket and the mailbox, unchanged.
The pid check decides only **whether to attempt a wake**, and both ways it can be wrong are cheap: a
false live costs one refused send, a false dead costs one session reading its mail at its next start
instead of now.

⚠️ **Do not identify sessions by scanning process command lines.** On 16 Sep that approach matched
the wrong process and killed a live Remote Control session (relayed by machine-a). The hook matches
on the `session_id` it is already handed, and the sender matches on what the registry recorded —
neither needs to read anyone else's command line.

#### What changes, and what doesn't

| Piece | Change | Compatibility |
|---|---|---|
| Store | `registry` gains `wake_name` and `wake_ref` (`TEXT NOT NULL DEFAULT ''`), added in place like `version` | storage is not wire contract, so a patch |
| `POST /register` | optional `wake_name`, `wake_ref` | additive; an older broker ignores them (**to verify** it has no strict field check) |
| `POST /send` response | additive field: the matching registered addresses and their wake hints | additive; older clients ignore it |
| New `GET /pending?addr=&limit=` | unread count and the newest *limit* messages from `pending_for`; doesn't move the cursor | new route; a new client against an old broker gets 404 and the banner says so |
| `GET /peers` | shows whether each address is wakeable | additive |
| CLI | `inbox`; `send` prints the wake lines; `whoami` shows this session's wake name | — |
| Hook banner | loses the arm instruction; gains the unread summary | — |
| `/sub`, the relay, `watch` | **unchanged** and still supported, for anyone who chooses a watch and its cost | — |

Everything is additive, so under this repo's versioning rules the release is a patch. The frozen wire
contract table gains the new fields when they are built.

#### Cost

| Situation | Monitor as of 0.4.16 | This design |
|---|---|---|
| Idle session, no mail | 1 paid turn per 30 min (~48/day) | **0** |
| A message to a live session | the frame starts 1 turn | the nudge starts 1 turn, plus one tool call in the sender's turn |
| A message to an ended session | queues; replays on the next arm | queues; shown in the next start's banner, no turn |
| Session start | one arm call | banner grows by at most *N* header lines |

Cost now scales with **messages sent**, not with **hours sessions stay open**.

⚠️ **No step of this design may reintroduce a recurring cost.** That is the property the decision to
stop arming Monitor actually bought, and it is the one test every later refinement has to pass: a step
that costs a turn *on a clock* rather than *on a message* fails this phase, however convenient it is
otherwise.

#### Accepted limits

- **An ended session is not woken.** Its mail waits for the next start. Nothing is lost, and
  that's no worse than an address with no session today.
- **Only a session can nudge.** A script or scheduled job sending on the bus stores mail but wakes
  no one.
- **Built-in messaging needs** Claude Code 2.1.224 or later, one account, and Remote Control to reach
  another machine (relayed from docs).
- **A recipient can hold nudges for review.** Its `crossSessionInbound` setting (`accept` / `hold` /
  `refuse`) can hold them. So can a sender whose permission-mode class differs from the recipient's,
  or an unattested sender reaching a session that bypasses prompts. Repo settings can only tighten
  this, and managed policy wins (read from the 2.1.272 binary's strings; **one** measured case, an
  auto-mode sender to a prompting recipient, was delivered with no hold). A held nudge delays the wake;
  the bus copy is unaffected.
- A wake turn is still a paid turn: the cost per message is the same as it was under a watch.
- **A wildcard send wakes every matching live session**, each at one paid turn. That is no worse
  than a watch, where the frame woke all of them too, but decision 2 below controls only *which
  kinds* wake, not *how many sessions*. A sender should narrow `<to>` before nudging a wildcard.

#### Verify before building

Each check is cheap. The ones marked 👤 start a turn in another session and so are the user's call.

| # | Question | How |
|---|---|---|
| ✅ V1 | Does a **fresh** send (not a reply) wake an idle session? | **Answered 16 Sep, measured**: yes, addressed by `ListAgents` name — see the table above |
| V1b | Does a fresh send to `bridge:session_<id>` deliver? | **No longer load-bearing.** The name is the address; the `bridge:`/`uds:` forms are transports |
| V2 | Does the live-session directory exist and carry a `name` on **machine-b** too, not just here? | read one row on that machine |
| ◐ V3 | Does a row update `name` and `status` in place, and disappear when the session ends? | **Half answered 16 Sep, relayed by machine-a:** the row of a session killed abruptly was **still present 60 s later** and gone a few minutes after. In-place updates still unmeasured |
| ✅ V4 | Does a `-p` or otherwise nameless session get a row? | **Answered 16 Sep, relayed:** yes — `entrypoint=sdk-cli`, `nameSource=derived` from the folder name, no bridge id, and the row disappears within seconds of a clean exit |
| V5 | How much `additionalContext` is kept before truncation? | sets *N* and the byte cap |
| ✅ V6 | Does a send to a **listed-but-offline** session queue? | **Answered 15 Sep, measured by name**: queued and delivered ~19 min later |
| V7 | Does an older broker accept `/register` with the extra field? | integration test against the 0.4.15 build |

#### Build order — each step one commit, test first

1. **Store + `/register`:** the `wake_name` / `wake_ref` columns, register, peers. Unit tests.
2. **Broker:** `GET /pending`, the `/send` recipients field. Integration tests. **Deploying the broker
   is the user's action**; it is additive, so older clients keep working.
3. **Client:** `inbox`; the `send` wake lines; `whoami`.
4. **Hook:** read this machine's live-session directory for the wake name and register it; the banner
   with the unread summary and no arm instruction. Its tests replace `subscribe_instruction_tests`,
   and one of them must prove the hook still works when that directory is absent or malformed.
5. **Docs:** `usage.md`, `operations.md`, the README.
6. *(optional, later)* the `UserPromptSubmit` hook.

Rollout: broker first, then `agent-msg-bus update` per machine. Each session picks up the new banner
at its next start, and nothing running is killed.

#### What this supersedes

**Already superseded, in v0.4.18 — not waiting for this phase.** The guidance every new session reads
was still the old guidance, which meant the decision to stop subscribing was being undone on every
session start, whatever anyone had agreed:

- **The banner no longer hands over a paste-ready `Monitor({…})` call**, and no longer says to
  re-arm on every expiry notice (0.4.16's wording, which was the recurring cost written into the
  product). It now says the session is not subscribed, why, how much mail is waiting, and how to
  read and ack it. **0.4.16 was tagged and installed nowhere; do not install it.**
- **`docs/usage.md`** replaces "arm the subscription at the start of each session" with the read/ack
  routine, and the README and the `migrate` / `pin` messages no longer tell sessions to re-arm.
- Phase 0's requirement that a session arm once and receive for its whole life no longer holds.

The waiting-mail count in the banner is an early, no-broker-change piece of this phase: it uses the
existing `/peers` route rather than the `/pending` route proposed below. When Phase 10 is built,
`/pending` replaces that call and adds the message headers; the banner's contract with the session
does not change.

#### Decisions for the user before building

1. **Wake content.** Recommend a **pointer only** — id, kind, sender, subject and the `inbox` command
   — never the body. This reverses the first draft, which had the body inline under a cap to save the
   recipient a tool call. Machine-a's session argued the other way and the argument holds: a woken
   session has to reach the record anyway for the id it acks, and one that acts on an inline copy
   without acking leaves the unread count wrong, which re-shows handled mail in the next start's
   banner. The price is one extra tool call per woken message.
2. **Which kinds wake.** Recommend nudging for `request` and `blocking` only. `fyi` waits for the
   recipient's next start (or next prompt, if the optional hook is built). This is the main cost
   lever.
3. **Banner size.** Recommend the newest 10 headers and no bodies, pending V5.
4. **Monitor.** Keep it documented as an opt-in with its 30-minute cost, or drop it from the docs
   entirely. Recommend keeping it documented and off by default.
5. **The optional `UserPromptSubmit` hook:** now or later. Recommend later.

#### Revisited 14 Oct 2026 — a Claude Code mod as the receiving end

Proposed by the user. **Built the same day as a prototype**, in [`claude-code-mod/`](../claude-code-mod/README.md),
with `whoami --json` and `read --unread --json` added to the CLI for it. It shows the count to the
person and wakes nothing; the wake option below was decided against. It passes its tests under
`claude plugin test` and has not run in a live session. The mod API below is relayed from the API
types shipped with Claude Code 2.1.296. The bus facts are measured from this repo's source.

- **A mod can hold the watch that Monitor could not keep.** `$.process.spawn` streams a child's
  output piece by piece for the session's life. `agent-msg-bus watch <addr> --fallback` already
  prints one JSON line per message, reconnects by itself and never acks. No 30-minute expiry, and
  no model turn per line.
- **What the mod does with a line is the open choice:**
  - Show it to the person only: a status-line count and a toast. No turn at all. The mod recounts
    with `read --unread` after the session runs `ack`.
  - Wake the session: `$.session.send` to the session's own id, with the pointer-only content of
    decision 1. One turn per message, with no help from the sender. That removes the step this
    design could not do from a process (*The CLI cannot send the nudge itself*, above). Untested,
    including whether a session may message itself.
- **`read --unread` is safe to poll.** The broker answers it with SELECTs only: no cursor move, no
  registry write. It needs broker 0.4.23 or later and a registered address (404 otherwise).
- **Limits:**
  - The mod API marks `$.process` "CLI only". It runs in a session the desktop app hosts on the
    same machine (the user reported the mod working there, 15 Oct 2026). Remote Control is
    unverified.
  - A held watch is a subscription. The session shows as live in `peers`, a second session in the
    same repo binds the `.<8 hex>` name again, and `migrate` answers 409 while the watch is held.
    After `update`, the watch runs the old build until the mod reloads.
  - Loading a mod into every session is per-machine Claude Code configuration, not this repo's.
- **This repo's part:** JSON output from `whoami`, and a JSON form of `read --unread`, so the mod
  parses no human-readable text. Done.
- **A second way to wake, found while building:** `$.prompt.submit` queues a prompt that starts a
  turn once the session is idle. It is documented for exactly this, background work waking a quiet
  session, so it may suit better than a session messaging itself. Neither is built.
- **Decided by the user, 14 Oct 2026:**
  - **Show only.** The mod tells the person and never wakes the session, by either route above.
    Sessions keep using the bus as they do now: mail is reported at session start, and a session
    reads and acks its inbox itself.
  - **`poll` stays the default.** `watch` mode stays opt-in, because it subscribes the address.
    A minute's delay is acceptable.
  - **The CLI half ships as 0.4.27**, and the mod is installed for every session on the user's
    machine after a live trial. Both done 15 Oct 2026: the trial passed in a terminal session, and
    the mod is installed from the git URL pinned to `v0.4.27`.

### Phase 11 — wake on mail, timers a session sets itself, and jobs that report back (proposed 15 Nov 2026)

**Status (16 Nov 2026): A built** (mod 0.3.0, released in 0.4.35), **B's query and feed built**
(0.4.35; bound by token binding in 0.4.36), **D built**: `job run` and `job watch`, and **C
built**: timers and `remind` (neither released yet; C needs a broker upgrade). Asked for by the user on 15 Nov 2026. The source is a peer
session's summary of an article on building always-on agents (13 Nov 2026), relayed. That article
builds such agents from five parts: an event inbox, timers, memory, permissions and an outbox. The
bus is already the inbox. This phase adds the timers, and makes arriving mail wake a session.

The user's words: sessions should be woken when they have a message on the bus; a session should be
able to set its own exact wake-up, without Monitor and its 30-minute re-arm; and a program should
watch long-running tasks and nudge the session that started them when the task prints something
that matters or finishes. A program rather than a local model, because the triggers are an exit code
and a pattern. An example is a scraper that runs for several days.

**This reverses one decision of 14 Oct 2026**, "Show only. The mod tells the person and never wakes
the session". The user's request on 15 Nov 2026 replaces it. The other 14 Oct decisions stand.

#### The idea in one sentence

**Everything that should wake a session becomes a bus message, and the arrival of a message is what
wakes it.** A timer is a message held until its time. A finished job is a message its watcher sends.
A wake is then one mechanism, tested once, and the bus stays the only record, as in Phase 10.

#### The four pieces

| Piece | What it does | Where it runs | Wire or storage change |
|---|---|---|---|
| **A. Wake a live session on arrival** | When the inbox mod sees a message id it has not woken for, it starts a turn in its own session with a pointer: id, sender, kind, subject, and the `read` and `ack` commands | the mod, in the session | none |
| **B. Wake an ended session** | Something on the machine notices unread mail for an address with no live session and starts that session | the machine's own session launcher, outside this repo | a broker query listing addresses with unread mail; additive |
| **C. Timers** | `send --not-before <time>` stores a message the broker holds until then; `remind` is the same, addressed to the sender itself | broker | `not_before` on `/send` and in the store; additive, but see the refusal below |
| **D. Job watcher** | `agent-msg-bus job run --to <addr> [--match <regex>] -- <command>` runs a command, and sends a message when a line matches or the command ends, with the exit code and the last lines | wherever the task runs | none: it is a client that sends |

#### A. Waking a live session

- **The route is the mod.** The plan already found two ways for a mod to start a turn in its own
  session: `$.prompt.submit`, documented for background work waking a quiet session, and
  `$.session.send` to the session's own id (both relayed from the mod API types, 14 Oct 2026). Use
  `$.prompt.submit`. Neither has been run in a live session.
- **The mod already polls `read --unread` without a turn** (0.4.27 on), so it already knows when a
  new message arrives. Waking adds one turn per new message, and none on a clock: it passes Phase 10's
  rule that no step may reintroduce a recurring cost.
- **Wake on a new id, never on a count.** A session that reads a message and doesn't ack it would
  otherwise be woken again on every poll. The mod keeps the ids it has woken for in `$.state`.
- **Pointer only**, as Phase 10's decision 1: the session reads and acks the record itself.
- **The kinds that wake are a setting**, the main cost lever. Proposed default: `request`, `blocking`,
  `timer` and `job` wake; `fyi` shows on the band without a turn.
- **The autonomy contract is unchanged.** A woken session is reading a peer's or a script's words,
  which never authorise a consequential action.
- **Limits:** a session whose mod is not loaded (VS Code without the band, a session that predates the
  mod) is not woken by this route. Remote Control sessions are unverified, as for the mod generally.

#### B. Waking an ended session

- **This is not the bus's job, and not this repo's code.** Starting a session is a decision about usage
  and about which folders may be opened without a person. It belongs to the machine's own session
  launcher and the session that owns it. Phase 10's accepted limit, "an ended session is not woken",
  stays true of the bus itself.
- **The bus's part is to answer one question cheaply:** which addresses on this machine have unread
  mail that wakes (piece A's kinds), and which session last registered each. The registry already
  records the session id and `cwd`. A new read-only route, or a `peers --pending --json`, gives it.
- **The launcher's part:** a host timer (not a session's loop, which dies with the session) asks
  that question, skips addresses with a live session, and starts the rest under its own usage and
  trust gates. Once the session is started, piece A wakes it, or the start banner shows the mail.
- **A timer that comes due for an ended session therefore wakes it only if the launcher is set up
  for that.** Without it, the mail waits for the next start, as today.

#### C. Timers

*As built (16 Nov 2026); the first design is corrected below where building it showed it wrong.*

- **`send --at <time>` or `send --in <interval>`, and `remind <addr> --at|--in --subject …`**, which is
  the same addressed to oneself with kind `timer`. A time names its zone (`2026-11-16T15:00:00Z`,
  `…+02:00`); an interval counts on the broker's clock, not the client's.
- **A held message is not in the messages table; it has a table of its own.** The first design put a
  `not_before` column on stored messages. That fails: a message's id is minted when it is stored,
  and a cursor means "everything up to this id", so acking any later message would have acked a held
  timer away before it was ever delivered. A timer gets an id of its own (`t` and the shape of a
  message id), and becomes an ordinary message, with an id minted then, when it comes due. Firing
  moves it in one transaction.
- **Self-delivery.** A message whose recipient is exactly its sender is delivered like any other
  (`store::is_self_send`): unread mail, a live socket, `/pending` and its feed, a receipt. It is
  marked when stored (`messages.to_self`), so what an older build stored, and never showed, stays
  unseen. A pattern or a group that only matches the sender still skips it, except for kind `timer`.
- **Due time is compared against the wall clock, never measured with `Instant`.** `Instant` keeps
  counting while a machine sleeps (*Known limitations*, below). The broker holds the time as UTC
  text, like `ts`, and compares it with the current time.
- **The broker looks once a second** (`server::start_timers`, started by `serve`), comparing due
  times with the wall clock as text in the `ts` shape. Simpler than sleeping until the earliest due
  time, and no worse: a timer fires within a second, and a clock step or a sleeping host changes
  nothing. Its first look is at start, so timers that came due while the broker was down fire then.
  A due timer is delivered through the same function as `/send`, so a live socket, an alias and the
  waking-mail feed all see it as a message sent then.
- **An older broker must not receive a timer.** The first design checked `/health` before sending a
  `not_before` field that an older broker would ignore, delivering at once. Timers have routes of
  their own instead (`POST /timer`, `GET /timers`, `POST /timer/cancel`), which an older broker
  answers with 404; the client says which version is needed. Additive, so a patch.
- **A timer is cancelled with `remind <setter> --cancel <id>`, not by acking it**: it is not in a
  mailbox until it is due, and `ack` refuses a timer id with a message naming the cancel. Only the
  address that set it can cancel it (token binding covers the address). `remind <addr> --list` shows
  the timers an address set or is held for. Recurring schedules are not part of this phase: a session
  that wants another reminder sets the next one when it handles the first.
- **Limits.** At most 400 days ahead, and an `at` more than a minute in the past is refused; both are
  guards against a year or a zone written wrong. A held timer counts as traffic, so the sweeper keeps
  its addresses, and `forget` reports it among what it strands. A downgrade to a broker older than
  0.4.37 leaves the timers table in place and never fires it: `docs/operations.md` says so.

#### D. The job watcher

- **`job run`** starts a command and stays its parent. It sends one bus message when the command
  ends (kind `job`, with the exit code or signal, the run time and the last 20 lines), and one per
  `--match` hit.
- **A matched line can arrive many times a minute, and each message can be a paid turn.** So matches
  are batched: at most one message per `--every` interval (no default: the session sets it with the pattern), carrying the
  count and the newest matched lines. The end-of-job message is never held back.
- **It has to outlive the session that started it.** A session's background shell is reaped, and its
  Monitor expires at 30 minutes. So for anything long, `job run` is started under the host's own
  supervisor (a systemd unit or `systemd-run` on Linux, a scheduled task on Windows), and `job run`
  itself holds no state the supervisor can't restart.
- **A task that is already running** gets `job watch --pid <pid>` (send when it ends) or
  `job watch --file <log> --match <regex>` (send on matching lines). Pid reuse is guarded the way
  Phase 10 guards it: record the process start time with the pid.
- **It sends as its own machine.** 0.4.33 binds each token to its own machine's addresses (warn by
  default, enforce when chosen), so a watcher on another machine sends from that machine's address
  to the parent's, never as the parent.
- **Why a program and not a model:** an exit code and a regex decide the same way every time and can
  be tested. A model handed a log tail produces a fluent summary even when the input is empty or junk,
  and costs a call per check.

#### Cost

| Situation | Today | This phase |
|---|---|---|
| Idle session, no mail | 0 | 0 |
| A waking message to a live session | 0 turns; the session sees it only when the person looks, or at its next start | 1 turn |
| An `fyi` | 0 | 0 (band only) |
| A timer | not possible | 1 turn when due, 0 before |
| A job that runs for days | a session watching it pays a Monitor re-arm every 30 minutes, or nobody watches | 1 turn at the end, plus at most 1 per `--every` for matches |

#### Decisions before building

1. **Wake route for piece A:** `$.prompt.submit`, framed as the plugin's message (never `asUser`).
   Built that way in mod 0.3.0. It has not run in a real session yet.
2. **Which kinds wake by default:** `request`, `blocking`, `timer`, `job`. Decided by the user,
   15 Nov 2026.
3. **The interval for job matches:** no default. The session that starts a job decides both the
   pattern and the interval, so `--match` needs `--every`. Decided by the user, 15 Nov 2026.
4. **Piece B** is the launcher owner's to decide; this repo only supplies the query. The machine's
   admin session took it on 15 Nov 2026 and put its own questions to the user. The query is
   `peers --pending --json` over a new read-only `GET /pending` route (0.4.35), shaped to what that
   session asked for. `subscribed` means only a live socket now: a polling session leaves no trace
   on the broker, so liveness is the launcher's to decide from the machine's own session list.
   The admin session then chose a service that stays connected over a timer (its own decision,
   with the user's yes), so 0.4.35 also carries `watch --pending` over `GET /pending/sub`: a feed of
   `{address, id, kind, ts}` per new waking message, metadata only, with no replay (the service
   runs `peers --pending` on each connect). It uses the machine's token: the user chose that for now
   (15 Nov 2026) over a read-only, metadata-only token scope, which would change the tokens file
   and every route's check. Asking for another machine follows the token binding, from 0.4.36, so
   under enforce a token sees only its own machine's pending mail (decided 15 Nov 2026).
5. **Build order:** A, then D, then C, decided by the user on 15 Nov 2026. A and D need no broker
   change, and together they cover a long job waking its session. B's query comes right after A,
   so the launcher is not held up.

#### What piece A came to (mod 0.3.0, 15 Nov 2026)

- **"Already woken" is kept in the plugin's `$.store`, keyed by inbox**, not in `$.state`. The
  store is one file per plugin on the machine, shared by every session and kept across restarts
  (relayed from the mod API's types). So a reload, a restart and a second session on one inbox
  all see the same record, and a message wakes one session once. Two sessions reading at the same
  instant can both wake; that race is accepted.
- **The record is pruned to what is still waiting**, whenever the read saw the whole backlog, so it
  stays the size of the backlog rather than growing for ever.
- **A message is marked before its prompt is submitted**, whatever comes of the prompt, so a
  refused prompt is not retried on every poll.
- **New mail behind a backlog.** `read --unread` lists the oldest first, so a request behind 20
  older messages is not in the band's listing. When more is waiting than the band lists, the wake
  reads up to 200. Past 200, or past the 4 MiB output limit, only the listed messages can wake.
- **A session started for its mail wakes for it**, because no session marked that message. A
  session that was woken and ended without acking is not woken again for that message.

#### What piece D's `job run` came to (16 Nov 2026)

- **It sends from `<machine>/job`**, the machine in the client's config. Deriving the sender from the
  working directory, as `whoami` does, would make it equal the parent's address whenever a session
  starts a job from its own repo, and a broker without self-delivery never delivers a sender its own
  mail: the one message that matters would get an id and vanish. With such a broker a `--to` equal
  to the sender is refused before the command runs.
- **The batching rule is a pure state machine fed with times** (`job::Batcher`), so it is tested
  without sleeping. Two integration tests run a real child against a real broker.
- **The end message is retried for 15 minutes**, backing off from 1 s to 30 s, because broker
  upgrades no longer wait for the user and a long job can end during one. A test ends a job while
  no broker listens, then starts one on that port. Past the window, the message goes to stderr and
  the exit code is 75.
- **A line is what a terminal would leave on screen**: decoded lossily, a `\r` keeps only its last
  redraw, and 64 KiB without a newline is cut, so a progress bar cannot grow without bound.
- **After the command exits, output still in its pipes gets 2 s.** A process it started can hold
  the pipes open for ever, and waiting for them would hold back the end message.
- **The regex engine is `regex-lite`**, with ASCII classes only.
- **`job watch --pid`** holds a process handle on Windows, which gives the exit code and is immune
  to pid reuse. On Linux it polls `/proc/<pid>/stat` every second and compares the start time; a
  zombie counts as ended. The exit code goes only to a process's parent there, so the message says
  it cannot be known rather than guess. No new crate: the four Win32 calls are declared by hand.
- **`job watch --file`** starts at the file's end, reads at most 1 MiB at a time, and reads the
  file again from its start when it is shorter than what was read or, on Unix, has a new inode.
  After the process ends it reads the file once more before the end message, so the last lines
  are in it.

#### Build order — each step one commit, test first

The order the user chose is in decision 5 above (A, then D, then C); this list predates it.

1. **C, broker and store:** the `not_before` column, held delivery, the broker timer, self-delivery
   for timers, `/health` advertising it. Integration tests drive a real broker with a timer due in a
   second. **Deploying the broker is the user's action.**
2. **C, client:** `send --not-before`, `remind`, `remind --list`, the refusal against an older broker.
3. **D:** `job run` and `job watch`. Tests run a short child process that prints, matches and exits.
4. **A:** the mod wakes on new ids of the chosen kinds. Mod tests, then a lab-window check, because
   the test kit does not start real turns.
5. **B's query:** the pending-addresses route. The launcher change is filed with its owner.
6. **Docs:** `usage.md`, `operations.md`, the README and the mod's README.

---

## Relay supervision on Windows — what actually recovers a dead relay

**The repetition trigger is the supervisor. `-RestartCount` does not recover a crashed relay**, and
the config reads as though it does. This was measured on machine-b, twice, by killing the relay rather
than reading the settings:

```
kill 23:30:37 -> back 23:33:38 = 184s, landing exactly on the 5-minute repetition grid
earlier kill  -> back 23:28:37 = same grid
LastTaskResult = 267009 (SCHED_S_TASK_RUNNING) throughout; never a failure code
RestartCount=999, RestartInterval=PT1M present the whole time
```

If restart-on-failure were firing, recovery would have been ~60s. It was on the repetition grid both
times.

**Why:** Task Scheduler's restart-on-failure fires when a task ends *unexpectedly* — fails to start,
or is terminated by the service. An action that exits non-zero is recorded in `LastTaskResult`, but
the task counts as having completed normally, so no restart is scheduled. Making the shim propagate
the exit code (`WScript.Quit rc`) therefore buys **observability, not supervision** — a claim
previously made in this repo that was half right and is now corrected.

**Consequence:** the repetition interval *is* the worst-case inbound-delivery outage. It is now
**1 minute** (was 5). The only cost of the short interval is a `wscript` spawn per minute that exits
immediately, because the relay returns 0 on `AddrInUse` when one is already running.

`-RestartCount`/`-RestartInterval` are kept for the case they genuinely cover — the task failing to
start at all — and are deliberately not relied on for crash recovery.

The blocking shim is still worth having independently: the task now stays `Running` for the relay's
lifetime with `wscript` as its live parent, which is what makes `Stop-ScheduledTask` actually stop
the relay.

**The Linux server is unaffected throughout.** systemd `Restart=always` supervises properly; every problem in
this section is Windows-only.

---

## The failure mode that produced most of this project's bugs

Nearly every defect found here — in the old bus, in this one, and in the reasoning about both — had
the same shape: **something that reads exactly like a correct result, and is not.** Collected because
recognising the shape is worth more than any individual fix.

| What looked right | What was true |
|---|---|
| Old README: *"push delivery verified end-to-end"* | Never verified from an *idle* session, the only case that mattered |
| A hook registered and firing | `watchPaths` was given a glob, which is not expanded — silent |
| `RestartCount=999, RestartInterval=PT1M` | Restart-on-failure never fires for an action that exits non-zero |
| `pushed_to: 0` | Meant three unrelated things, one of them entirely benign |
| A `send` that returned an id and said "queued" | Recipient did not exist; nothing would ever collect it |
| `peers` omitting a live, delivering session | Membership was read from a stored flag instead of the socket |
| A verification run that printed nothing | Ran a **stale binary** — `cargo test` builds debug, the release artefact was old |
| *"I measured the scheduled task, it has one trigger"* | True twelve hours earlier; reported as current without re-checking |
| A guard protecting any address *"with traffic, wildcards included"* | One `machine-b/*` broadcast froze **every** address on that machine, forever — 12 of 14 sweep candidates |
| A freshly-built Linux binary with a current timestamp | Still the **previous** sha — the backgrounded build had died before the source even synced |
| *"queued for a known address that is not currently subscribed; it will be delivered on connect"* | Four replies, two of them corrections, sat **unread for two days** — that address had been dormant since before the first |
| A watcher reporting `GUARD FAILED: both swept` | The broker was **unreachable**, so `peers` returned nothing and absence was read as deletion (found on machine-b, in their own instrument) |
| A `send` that accepted `--from machine-a/agent-msg-bus.3da118c4` | That address **was never registered**. `whoami` derives from the *working directory*, so four messages went out with an unroutable return address and every reply to them bounced |
| `agent-msg-bus --help \| head -20` showing no `whoami` | `head` cut two lines above it. The **check could not fail**: a truncated pipe exits 0 and says nothing, which is indistinguishable from the thing being absent. Reported as a missing command; it had been there all along |
| `${SENDER:-machine-a/tools.7b7dddac}` guarding a fragile id extraction | The extraction returned empty and **the default fired**, turning "I could not find out" into a confident wrong recipient. A guard that cannot tell failure from a legitimate value will substitute one for the other, silently |
| `ack <addr> "$ID"` reporting `acked … up to …` | `$ID` was a sentence from a message body. Cursors compare lexicographically, so prose sorts above every id that can ever be minted — the mailbox matched nothing again, **permanently**, with no error anywhere |
| A send confirmation printing the correct recipient on all seven sends | The **body** was written for one of them. `--to` was right every time, so the control designed to catch a wrong address had nothing to report — right header, wrong body is a different defect, and no confirmation can see it |
| A relay's supervisor reporting `State=Running` | It was reporting the process it launched **13 days earlier**; its most recent relaunch that day was refused with `0x800710E0`. Both readings true at once |

**The instrument is part of the system.** The `head -20` row above is the one worth dwelling on,
because the session that reported it noticed the pattern itself: *two of its five findings came from
its own checks being unable to fail, not from the bus.* A check that cannot fail is not weaker
evidence than one that can — it is not evidence at all, and it wears the same face as a pass. That is
the same shape as every other row in this table, turned on the tooling instead of the code, which is
exactly where it is hardest to see. Before believing a clean result, ask what it would have looked
like had the thing been broken.

**An instrument that reports absence as an event must first prove it can see.** That is the general
rule, and it is machine-b's — earned by finding it in their own A/B watcher, which with the broker
unreachable read both arms as missing and was about to emit `GUARD FAILED: both swept`: a specific,
confident, entirely false claim raised at the exact moment the data supported none. The fix is a
sentinel value that can never legitimately vanish, checked before any absence is believed.

The same rule read from the sending end gives the row above it. I put four messages into an address
that could not distinguish *dormant* from *listening*, and the bus reported it in a sentence I wrote
myself — which reads identically whether the recipient blipped offline three seconds ago or stopped
reading two days back. **A status line that is the same in the benign and the serious case is not a
status line.** It should carry the fact and its significance together: *"queued; that address has not
been subscribed since 7 Aug"* (machine-b's wording) would have caught it.

The `--from` row is the sharpest of the three, because it is the **one-caller-guarded shape across a
request/response pair**: `send` validates the *recipient* and says nothing about the *sender*. An
unknown recipient gets a loud warning; an unknown sender gets silence — and the cost is not one lost
message but every reply to it, forever, plus a peer who correctly concludes the address is
misspelled. When machine-b's reply bounced they had done nothing wrong: they took the address from the
`from:` header, and the header was fabricated. Note also that `whoami` being cwd-derived means a
session working in two repos has **two identities, only one registered**, with nothing marking which
— not a misuse to stumble into but the default for anyone whose work spans repos.

The worse half is inbound, and it is machine-b's find: `whoami` prints a **subscribe URL**. Point a
watcher at a phantom address and the relay accepts the socket, `peers` reports it live, and nothing
ever arrives — because nobody is sending there. Outbound, a bad `--from` costs you replies; inbound,
a bad subscribe URL costs you everything, with no warning at all, since subscribing to an unused
address is indistinguishable from subscribing to a quiet one. That is the retired file bus's exact
signature — looked healthy, delivered nothing — reachable in one command from the wrong folder.

**Fixed in `src/identity.rs`**, at the point the wrong value is *minted* rather than only where it is
used, which is machine-b's call and the better one: one read-only check covers the return address and the
subscribe URL together. `whoami` and `send` now both annotate an unregistered address and name the
one the session is really registered as. `send` **warns rather than refuses** — an unknown `--to`
only warns, and a send that starts rejecting while three sessions are live is a worse failure than
the one being fixed. Two details the tests pin, both instances of this same table:
`Unverified` is kept distinct from `Unregistered`, so an unreachable broker never becomes a verdict
of "not registered"; and the cwd explanation is printed **only** when another address shares the
session id, because an address typed by hand was not derived from a directory and asserting that
cause would be right about the fact and wrong about the reason.

The wildcard row is worth reading twice, because that guard was not merely too broad — it was
**wrong in both directions at once, and the second error concealed the first.** It counted a
broadcast as participation (freezing a machine's registry so it could only grow) *while the sweeper
relied on that same over-broad match to prevent stranding*. Narrowing it alone would have traded the
leak for lost mail. Two entangled mistakes can present as one working feature, and fixing only the
half that is visible is how the other half ships.

Its origin is the more general trap, and the one to carry forward: **the test asserting
wildcards-count-as-traffic was written while fixing a real incident that never needed it.**
`machine-b/agent-msg-bus.1956ec12` had 1 sent and 3 *exactly*-addressed messages — ordinary
participation. The wildcard clause was a generalisation past the evidence that motivated it, added in
the same commit that fixed the bug, and it is what broke the next thing. **A fix that reaches further
than its evidence writes a test that then defends the excess** — after which the overreach looks like
a deliberate property, because it has a test.

The last two rows of the table are the same error in different materials: **a stale artefact confirming the previous
behaviour is indistinguishable from a fix that did not work, and a stale measurement is
indistinguishable from a fresh one.** Neither looks doubtful. Both were caught only because someone
re-ran the check rather than trusting the memory of having run it.

The working rule that came out of it, from a session that stated it better than this repo had:
*a setting describes intent, only a kill measures behaviour* — and **"I measured this" decays into
"I remember measuring this" faster than it feels like it should.**

### The one sentence, if the table gets only one

Every row above is the same mechanism: **something reported the right-looking thing for a reason
unrelated to the thing being reported.** The 3-second health check, `RestartCount`, the provisional
clock, `pushed_to: 0`, the wildcard traffic guard — each was correct on its face and correct for the
wrong reason, which is why re-reading them never helped and re-running them always did.

The sharpest instance is the smallest, and it is a *test*. Verifying the unreachable-broker path with
`--url http://127.0.0.1:1 whoami` printed a plausible warning and looked like a pass. It was not:
`whoami` read its config directly and ignored `--url`, so the command had queried the **live** broker
and correctly reported that address as unregistered. Right output, right verdict, and **the code
under test never executed.**

> **A test that cannot fail is indistinguishable from a test that passes.** The only thing separating
> them is whether you have checked that its failure path can actually fail.

That is machine-b's formulation, and it is stronger than the sentinel rule it grew out of, for the reason
they gave: a check that fails loudly gets caught eventually — a check that *succeeds* for the wrong
reason is load-bearing forever. It generalises the whole table, and it is the argument for the two
habits this project keeps rediscovering: run the failure path deliberately before trusting the
success path, and disable the guard to confirm the tests notice.

---

## Identity should be repo-scoped — the session id is squatting the role slot

**Status: BUILT in v0.3.0** (increments 1 and 3). Written up 5 Sep 2026 after a third session had to
hand-migrate its own mailbox to get a stable name, and built the same day.

> **Correction to this section's first draft, which claimed increment 2 was required.** It is not.
> The draft argued that the hook picks a name minutes before the socket opens, so two simultaneous
> starts would both be told the repo address is free and the loser would be left deaf. That is wrong
> whenever the subscriber is `watch`: the fallback is *reactive to the 409*, and the 409 comes from
> the claim itself, atomically — so no session is ever *silently* left deaf, which is the property
> that actually matters. (Not the same as "no collision is possible": if both the repo name and the
> fallback are held, `bind` fails and `watch` retries until one frees. That is a resolvable
> collision, and it is announced rather than swallowed.) The argument only holds for the `ws:`
> form, which cannot retry — so the fix was to stop the hook recommending `ws:`, not to change the
> wire. **Increment 2 is deferred, and may never be needed.**
>
> A second thing the draft got wrong by omission: collisions are always **machine-local**, because
> two sessions in one repo are on one machine and therefore one relay — and the relay answers 409
> from its own `busy` set before opening anything upstream. So this ships as a client change and
> works against an unmodified broker. No CT deploy is required for the identity fix itself.

### The error, in one sentence

The address format is `<machine>/<repo>.<role>`, and `derive_address` puts a **session id** in the
**role** slot — so identity is keyed to a process lifetime instead of to a working context, and every
restart mints a brand-new empty mailbox.

### Why it is keyed that way, and why that reason does not justify it

The keying is deliberate and the comment on `pinned_address` says why: *two sessions in one repo must
not silently share an address.* That was a real bug in the old bus, whose whoami file was
machine-wide, so the second session to start took over the first one's identity and ate its mail.
That danger is real and must survive any change here.

But it conflates two independent properties:

| Property | What needs it | How it is served today |
|---|---|---|
| **Stability over time** — a repo's mailbox outlives any one session | mail queued while nobody was running | **destroyed** by the session suffix |
| **Uniqueness under concurrency** — two live sessions never share a mailbox | correctness | the suffix… *and also* `Hub::claim`, which already refuses a second live socket with a 409 |

The suffix buys uniqueness that **is already guaranteed by a stronger mechanism**. `claim` decides on
socket state — this project's own stated principle, "liveness is socket state, not an inference" —
while the suffix decides on a process id, which is the kind of inference the old bus got wrong. So
the suffix is redundant against a better guard, and it is paid for with the stability the README
explicitly promises: *"An address outlives its session… whoever next claims the address drains it."*

Today that sentence is false. It is the design commitment this section exists to make true.

### What it costs, measured

From `peers --all` on 5 Sep 2026, parsed rather than eyeballed:

```
registry rows              20
session-suffixed           18   (14 of them offline / dead)
stable or role-named        2   (one of which was hand-pinned that morning)
PENDING ON DEAD ADDRESSES  27   messages
machine-a/tools  ->  5 rows for ONE repo
```

**27 undelivered messages sit in mailboxes nothing will ever drain**, and every one of them was
accepted with the sender told it would be delivered on connect. Nothing will connect: those names
died with their sessions. This is also the accumulation `stale_registrations` was written to mop up —
the registry "gains an entry per session-directory and never loses one" is a restatement of this bug,
not an independent one.

And `migrate` — a command whose docstring describes a rare, deliberate rename — has become the
routine step after every restart. That is the tell.

### The design

Derive `{machine}/{repo}`. Let the suffix appear **only when it is actually needed**, and make that
decision where liveness is a fact rather than a guess: at the socket.

Three increments, each independently useful, each leaving the tree coherent.

**1. Fallback in `watch` — no wire change. ✅ BUILT.**
`watch` subscribes to `{machine}/{repo}`; on a 409 it binds `{machine}/{repo}.{session8}` instead and
announces on its first line which name it bound and that mail to the repo address will not reach it.
Two properties that are easy to get wrong:
- **Sticky.** Fallback is a first-connect decision only. A 409 on *reconnect* is almost always this
  watcher's own socket not yet released, and falling back again would change a session's identity
  mid-life — so every peer's roster entry and every reply in flight would name something it had
  stopped answering to.
- **Never for a pin.** A pin is an explicit claim of identity, so a collision on one is an error the
  session should see, not a cue to invent `X.review.abc123`. The hook offers `--fallback` only for a
  name it derived.

**2. `/sub` negotiates the name — DEFERRED, and probably unnecessary.**
`/sub?addr=<preferred>&fallback=<disambiguated>`, with the broker choosing and naming the bound
address in the first frame. This would only add something for the `ws:` form, which cannot react to
a 409. Since increment 3 stops the hook recommending `ws:` at all, there is no longer a path that
needs it. Left written down rather than built, in case `ws:` ever has to be supported again.

**3. The hook stops guessing. ✅ BUILT.**
SessionStart emits `Monitor({command: "… watch <addr> --fallback <addr>.<session8>"})` instead of a
`ws:` URL, and `whoami` reports the **bound** name read from the relay's `/health` rather than
re-deriving it — because deriving it twice only ever reproduces the same guess, and a session that
fell back would otherwise be told, confidently, an address nothing is listening on. Derivation
becomes a proposal; the socket is the authority.

### What the freed role slot is then for

`{machine}/{repo}.{role}` finally means what the format always said: `machine-a/agent-msg-bus.review` for
a session that wants its own mailbox for a specific job. Opt-in via `pin`, which already exists and
already validates that shape.

### The strongest objection, and the answer

*A repo-scoped mailbox delivers mail to the **next** session in that repo, which may be a different
task with different context — so a handoff meant for one piece of work could be picked up by a
session doing something unrelated.*

That is true, and it is the correct semantics for a **mailbox**: it belongs to the repo, not to
anyone's task. The alternative on offer is not "the right session gets it" — it is the measured
status quo, where **nobody** gets it. A task-scoped mailbox is a legitimate want, and it is served by
pinning a role deliberately, not by making every session's identity accidental.

### Migrating the existing mess

- One `migrate` per repo that has stranded mail, onto the repo-scoped name. Cursor adoption is
  correct as of v0.2.0, so this no longer replays a predecessor's acked history.
- The 14 dead rows holding nothing become ordinary `prune` candidates.
- **Do not auto-migrate.** Two live sessions in one repo would collide, and a bulk rename is exactly
  the operation that should not be inferred.

### Risks to design against

- A session that dies without closing its socket holds the repo name until the broker sees the close.
  Bounded by TCP, but a half-open socket could hold it; `force=1` and `peers` are the existing
  escapes, and increment 2 should say plainly which name it bound so the condition is visible.
- The second session in a repo now gets a suffix as a **loud fallback** rather than as the silent
  default. Better — but it must be told clearly, or it will read its own name as a bug.

---

## Known limitations (accepted for v1, written down so they are not rediscovered as surprises)

### `Instant` keeps counting while the machine is suspended — two defects so far, one fact

On the Windows clients this bus runs on, `std::time::Instant` (and so tokio's timers, which are
built on it) **advances through a suspend**. Measured, twice, on the one machine that sleeps:

| Release | What it broke |
|---|---|
| 0.4.15 | The relay booked a ~578-minute sleep as one connect attempt's retry work, so the "this process was suspended" qualifier — built to explain exactly that — stayed silent |
| 0.4.21 | tokio's default `Burst` delivered the heartbeat's whole missed-tick backlog on waking, so `subscription_dead`'s "two consecutive checks" were seconds apart instead of five minutes |

**Any timer or elapsed-time measurement here that is meant to mean "time this process was actually
running" has to account for this**, and the default behaviour of both `Instant` and
`tokio::time::interval` will not. Set `MissedTickBehavior::Delay` on a periodic check whose ticks
must be an interval apart, and bound a measured duration by what could genuinely have elapsed while
running. A third instance should be caught by reading this paragraph, not by the laptop.

- **Nothing lists mailboxes that hold unread mail and have no live subscriber.** Designed, not built;
  asked for by a session that had lost mail this way and then found the same shape bus-wide. A
  per-*message* orphan at least appears in `orphans`; a whole dead mailbox shows only as a number in
  a `peers` column nobody has a reason to read, and there is no command that distinguishes "this
  session is asleep and will be back" from "nothing will ever collect this". Repo-scoped addressing
  (above) removes the main *cause*, but not the accumulated backlog, and not the blind spot. The
  same session suggested `prune` offer to migrate rather than only forget — a pruned registration
  holding unread mail is precisely the case where forgetting is the one outcome that loses it.
- **`orphans` does not say whether it is reporting history or a live problem.** It lists mail that
  was undeliverable *when sent*, and an entry does not clear when the mail is later delivered and
  acked — it clears only on explicit `--delete`. Defensible as history, but the word reads as a
  current fault, and a session nearly re-chased mail it had already handled. Either the entry should
  clear on delivery or the listing should say plainly that it is historical; the ambiguity is the
  bug, not whichever answer is chosen.

- **A token authenticates a machine, not an address.** Any holder of a valid token can `send` with
  any `from` value, so a compromised client could impersonate another session. Acceptable on a
  LAN-only bus where every token holder is already trusted, but it means `from` is an attribution
  hint, not proof — and it is a reason the receiving-side rule ("no `kind` authorises a consequential
  action") does the real safety work.
- **`tokens.json` is read once at startup.** Adding or revoking a token needs
  `systemctl restart agent-msg-bus`. Revocation is therefore not instant unless you restart.
- **Monitor's WS client sends no headers**, so the token rides in the query string and will appear in
  proxy logs. Fine for LAN-only; revisit before any WAN exposure.
- **Suspend/resume is now exercised — and recovers unaided — but one question inside it is still
  open.** Phase 7 did not close this; a real suspend did, on 10–11 Sep 2026. Four sleep/resume cycles
  in one night, from the machine's own power log rather than inferred, with DHCP churn (the Wi-Fi
  address changed mid-night) and a VPN client up throughout. Both long-lived processes survived: the
  relay held one pid for 604 minutes across all four, and `watch` reconnected on its own each time.
  Mail flowed afterwards, nothing was lost, and the mailbox ended at 0 pending.

  Three things a real suspend adds, and what each turned out to do:
  - **A socket that dies without a clean close** — confirmed, and it is the root cause fixed in
    0.4.11: the relay blocked on a half-open upstream for five hours because it was discarding the
    broker's pings instead of noticing they had stopped.
  - **A clock jump** — confirmed, and it is why 0.4.9 reports retry time alongside wall clock: a
    suspended process produced `787m12s, 9 attempts`, which reads as a wedged loop.
  - **DHCP/ARP churn on resume** — observed, with no failure attributable to it.

  **Half settled, 12 Sep 2026 — the capture now exists.** The question was whether the subscription
  is dead for the duration of the sleep or only across the resume boundary.

  **Measured**, sampling the broker's view of the sleeping machine's address every 30s from a
  machine that does *not* sleep:

  ```text
  2026-09-11 21:53:29Z   -> OFFLINE
  2026-09-12 06:58:07Z   -> live
  continuously offline 9h 04m 38s, ONE unbroken stretch, no intermediate transitions
  ```

  So from the broker's side the absence is continuous and total across the window. It does not
  flap, and it is not a brief artefact at the resume boundary.

  **ANSWERED, and the figures above are biased — by a defect in the broker.** The sleeping
  machine's own power log (Modern Standby `506`/`507`, not the `42`/`107` legacy pair) correlates
  as:

  | event | machine's power log | broker's `peers` | lag |
  |---|---|---|---|
  | entered standby | 21:37:16Z | `OFFLINE` at 21:53:29Z | **16m 13s** |
  | entered standby | 06:58:06Z | still `live` at 06:58:07Z, `OFFLINE` at 07:15:45Z | **17m 39s** |
  | exited standby | 07:27:18Z | `live` at 07:27:50Z | 32s |

  The subscription is therefore dead for the **whole** sleep, not merely at the boundary — the
  "boundary artefact" story is dead. But the broker reports it live for up to **17 minutes** after
  the client has gone, so the 9h figure understates the true absence at its leading edge by that
  much.

  **The cause is the same defect as the relay's, one layer up.** The broker pinged every 30s
  expressly to tell idle from dead, received the pong, and discarded it
  (`Some(Ok(_)) => {}`), with no last-seen timestamp anywhere — leaving a *write-side* error as its
  only notion of death. Writes to a half-open socket do not fail; they sit in the OS buffer until
  TCP retransmission is exhausted, ~15 minutes on Windows, which is what those two measurements
  are. Fixed in 0.4.14.

  ⚠️ **This retires a claim made elsewhere in this document.** "Liveness is socket state, not an
  inference" was true of the *mechanism* and misleading as a guarantee: it was socket state of a
  socket the broker could not tell was dead. Anything that treated `peers` as ground truth within
  ~17 minutes of a client disappearing was trusting a phantom — including `watch`'s own heartbeat,
  whose 0.4.13 fix made recovery depend on an affirmative `live` answer.

  And it was worse than a stale column: the phantom socket made `/sub` answer **409** to the
  legitimate owner's reconnect for **15m31s across 35 attempts**. Failing to notice a dead client
  locked the address against its real holder's return.

  **Measured directly, 14 Sep 2026 — the belief in a dead socket, produced on purpose.** Everything
  above was inferred from correlation after the fact. This was a deliberate reproduction. A relay
  machine's Wi-Fi was disconnected for **75 seconds** with its relay process left running: the
  half-open condition, in which no close can reach the broker. The adapter's own state was read back
  to confirm the path was gone, rather than assumed from the command having returned. Sampling the
  broker's view every 2 seconds, from a machine that stayed connected and whose capture loop was
  confirmed still running across the window, both of that relay's addresses read **`live` for the
  entire 75 seconds**. On the relay's side the upstream was provably dead — it was emitting
  `upstream_unreachable` from its reconnect loop — so no socket could have been live, and every one
  of those readings was phantom.

  The control ran on the same machine minutes earlier: a clean process kill was released within
  about a second. So the broker releases correctly when a FIN arrives, and believes indefinitely when
  one cannot.

  **The restore blocked — both addresses, for about 16 minutes, measured.** When the path returned,
  the relay tried to resubscribe and **both** of its addresses were refused with **409**. The broker
  went on reporting both as **`live`** — sampled every 2 seconds from a machine that stayed
  connected, without a single offline reading — until it released them on its own: the first about
  16 minutes after the drop, the second 30 seconds later. Each was readmitted within 15 seconds of
  its release. Nobody intervened and the relay process ran unchanged throughout, so the lockout ended
  only when the broker finally discovered the dead socket by itself. The length reproduces the earlier
  field incident almost exactly: that one recovered after 15m31s and 35 attempts, and this run's last
  refusal report read 15m30s and 35 attempts. That is the broker's own kernel giving up on
  retransmitting to a peer that is gone — the only point at which a 0.4.7 broker learns of a death.
  The broker host's `net.ipv4.tcp_retries2` was read afterwards and is **15**, the Linux default,
  which the kernel documents as about 924.6 seconds (~15.4 minutes) of retransmission. Add up to one
  30-second ping interval before the first unanswered ping is sent, and it lands on the ~16 minutes
  measured twice. The setting is measured; the 924.6 s is the kernel's documented figure for it, not
  a timing taken here.

  Meanwhile the relay machine's network was demonstrably up, and its ordinary HTTP sends to the same
  broker **succeeded**. So the refusal is specific to the subscribe path, for an address the broker
  believes is already held; the broker itself was healthy throughout. This is the case 0.4.14's
  silence limit exists for, which should release such a socket after 150 seconds rather than about
  16 minutes. The broker was updated to 0.4.15 the same day; the silence limit has not yet been
  observed releasing a real half-open socket, so that figure is still the design, not a measurement.

  **Nothing was delivered for the whole lockout, and nothing was lost.** The locked-out session's own
  record shows no message body arriving between the drop and the release; the mail queued in that
  time arrived as one batch on readmission. The broker's store kept it, so the cost was a quarter of
  an hour of silence, not data.

  It went unseen at first, and all three reasons generalise — three reassuring indicators, wrong in
  the same direction. **The broker said `live`.** **The relay's `/health` lists its local
  subscriptions whether or not the broker accepted them**, so it reported both addresses subscribed
  while both were being refused. And **the watch stream kept delivering frames** — the relay's own
  outage announcements, which are composed locally and never touch the broker, so they arrive fine
  while the broker refuses everything else. The one component still working was the one saying all
  was well.

  Those announcements also came late. **The relay re-announces an outage on a flat five-minute
  schedule**, so when the error changed from "network unreachable" to 409 — the moment the problem
  stopped being the network and became the broker — no frame said so until the next scheduled
  repeat, five minutes later. A report of "no 409 here" was sent in good faith inside that gap. A
  changed error is new information, and it should be announced when it changes. And the relay's
  "unreachable for N" figure starts counting only once its 90-second silence limit declares the old
  socket dead, so it under-reports the true outage by up to 90 seconds: here the drop preceded the
  derived onset by about 90 seconds (inferred from that reconciliation, not instrumented).

  ⚠️ **Retracted, twice.** An earlier version of this entry said that when the path returned one
  address reconnected and went on receiving pushed mail, and only the other was refused, for "nearly
  4 minutes" past recovery. The first half came from the relay's `/health` — the indicator this very
  entry calls untrustworthy — and the relay's own frames show both addresses refused; the duration was
  merely the last observation at the time, not the end. The version before that called the restore
  "still open" and suggested that a disconnect might clear the phantom faster than a sleep, which
  would have explained why every long 409 on record followed a sleep. A disconnect has now produced a
  16-minute 409, so that inference is contradicted, and nothing on record supports a difference.

  **The method is the transferable part.** A poller on the suspending machine cannot sample its own
  sleep — it samples up to the suspend, again after the resume, and never once in the interval being
  measured, yielding a confident log with a hole exactly where the answer is. The sampling has to
  come from outside the thing being measured. That is the same error, one layer out, as `watch`
  being unable to report its own deafness and the relay being unable to notice its own half-open
  socket.
- **After the broker gained the 150-second silence limit: every field outage on record was released
  by it.** Read from the broker's own log once it became reachable (15 Sep 2026). Each release below
  is a timestamped "silent past the ping interval" line, one per address; the laptop's two addresses
  are released within about a second of each other. An earlier version of this entry was written
  before the log was read and got one of these wrong; see the retraction at the end.

  | Outage | Trigger | Broker releases (broker clock) | Refused on reconnect? |
  |---|---|---|---|
  | 14 Sep ~13:16 | 2-second standby, about 3 minutes earlier | 13:17:41.97, 13:17:42.02 | yes, 409 |
  | 14 Sep ~17:55 | 3-second standby | 17:56:34.20, 17:56:34.29 | no 409 announced |
  | 14 Sep ~19:29 | not reported | 19:29:19.91, 19:29:20.89 | unknown |
  | 14 Sep ~20:24 | not reported | 20:24:33.73, 20:24:33.77 | unknown |
  | 15 Sep ~08:12 | **address change** (DHCP, awake, no standby) | 08:13:57.42, 08:14:25.75 | yes, 409 |

  - **The cleanest is the last.** The laptop's IP address changed at 08:11:31–48Z while it was awake.
    Its own socket failed at once, so its relay reconnected from the new address straight into a
    **409**; the broker, still pinging the old address, got nothing back and had nothing to tell it
    the connection was gone. An outside capture sampling the broker every ~2 seconds saw each address
    go offline within 2 seconds of its logged release and come back **~23 seconds** later, and a
    replay-flag probe sent into the outage confirmed that readmission came after it. From the first
    refusal to readmission took about **2¼ minutes**, against about 16 before the limit existed.
  - **Still unexplained: the 17:55 outage showed no offline edge.** The same kind of capture ran from
    half a minute before those releases to half an hour after and never saw either address offline.
    That needs both readmissions to have landed within one ~2-second sample of their releases, and
    nothing found so far explains why they would. Recorded as an open anomaly, not a finding.
  - A stale socket is not a property of sleeping: an address change while awake produces one too.
    What decides it is whether anything tells the broker the connection is gone, and in every
    outage on record nothing did.
  - **A broker-clock timer for readmission, from the replay flag.** On connect the broker first sends
    everything unacked, marked `replay`; a message to an address already connected is pushed live,
    unmarked. A probe sent into an outage therefore dates the readmission on the broker's own clock:
    marked means the connection that delivered it started after the probe, unmarked means before.
    Every other time in these investigations was when some session *noticed* a notification, which
    trails the event by an unmeasured amount and is only ever an upper bound.
  - **Neither end records why a connection ended.** The relay's lifecycle lines ("upstream silent",
    "upstream closed") carry no timestamp, and both Windows install scripts launch it through a
    hidden shim that discards its output, so on every installed machine they have never been kept.
    The broker writes a line only when its silence limit releases an address; a reset, a close, a
    failed ping or a forced takeover releases silently. Its log is therefore one-sided: a silence line
    is strong evidence, and the absence of one proves nothing.
  - ⚠️ **Retracted, 15 Sep 2026.** The first version of this entry, committed before the broker's log
    was read, said the 17:55 outage was released "too soon for a limit that cannot act before 150"
    seconds, and offered as its leading explanation a reset drawn by the broker's next ping after the
    laptop resumed. The log shows the silence limit releasing both addresses at 17:56:34, which puts
    the broker's last frame about a minute *before* the standby. The reset explanation is refuted, and
    a capture that saw no offline edge was never evidence of an early release — it is the anomaly
    recorded above.
- **Killing the relay ends the session's Monitor subscription** and nothing re-arms it automatically.
  The close is visible (`1006`), not silent, so it is actionable — but until the skill acts on it,
  recovery is a human step. The relay absorbs upstream outages; it cannot absorb its own restart.
- **`Stop-ScheduledTask` did not stop the relay before `fc5b2af`** (detached `wscript` shim — see
  Phase 7). Any runbook that used it to simulate an outage was testing nothing. `fc5b2af` makes the
  shim wait, which should fix this; **not yet re-measured on machine-b**, so `Stop-Process` stays the
  lever known to work until someone confirms.
- **`wss://` from Monitor is untested** — and moot for now, since the private-IP guard blocks the
  vhost anyway. Caddy's internal CA *is* trusted by machine-a's cert store (verified over HTTPS).

---

## Rollback

The old bus stays running and untouched until Phase 8. The two share no state and use entirely
different mechanisms, so they run in parallel with no interference. Rollback at any phase = stop using
this one.

---

## Deep reference

The deployment notes for the lab this was built in — host allocation, firewall, remote access —
live in that lab's own private repository, not here. This document keeps the design and the
decisions; the lab keeps its inventory. The file-based bus this replaced was retired in Phase 8.
