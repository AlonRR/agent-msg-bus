# Session mailboxes that drain into the repo mailbox: design

Status, 17 Dec 2026: increments 1 to 5 are built and released in 0.5.0 (13 Dec 2026). Increment 6,
turning the drain on at the broker, is not done. Decided: each session gets its own mailbox, and a
session's unread mail moves to its repo's shared mailbox once the session has been gone for a grace
period (D65 (e), 13 Dec 2026). No design choice is open: D66 to D72 are under *Decisions*. What is
left is the rollout (D71 (a)): the workstation runs it; the drain, then the laptop and the containers
are still to come, each with the owner's yes.

Each claim about today's behaviour names where it comes from: **read** (from the code, cited as
`file:function`), **measured**, or **inferred**.

## The problem

Three problems, one cause: a session has no mailbox of its own while it is alive, and no way to
hand its mail on when it dies.

1. **Connection load.** The inbox mod's default is `poll`, every 60 s (read:
   `claude-code-mod/hooks/register.tsx`, `begin` and `register`). Each tick spawns
   `agent-msg-bus read --unread --json`. That is one process and one `GET /messages` (read:
   `src/client.rs:read_unread`), on a connection that lasts as long as the process. The client
   closes first, so the TIME_WAIT lands on the client machine. On one Windows machine on 13 Dec
   2026: 144 of 275 TIME_WAIT sockets pointed at the broker port, with 78 Claude Code processes,
   against a 120 s TIME_WAIT (measured). That is about 1.2 new connections a second, which matches
   about 70 sessions polling once a minute (inferred). That machine had run out of ephemeral ports
   6 times since 1 Dec (relayed by its admin session).
2. **Wrong-session delivery.** Unpinned sessions in one repo all derive the repo address (read:
   `src/hook.rs:derive_address`, `repo_address`). With nothing subscribed they share one mailbox and
   one cursor, so one session's `ack` empties it for the others (measured 8 Nov 2026 on a throwaway
   broker). A reply meant for one piece of work can be read and acked by an unrelated session.
3. **Dead names.** Before v0.3.0 the session id was part of every address, so each restart got a
   new, empty mailbox. Mail sent to the old name was stranded: 27 unread messages across 14 dead
   addresses on 5 Sep 2026 (measured; `docs/plan.md`, "Identity should be repo-scoped", and the
   comment on `src/hook.rs:repo_address`). The fix then was to drop the session id and accept
   problem 2 as the price: "a repo-scoped mailbox delivers mail to the next session in that repo"
   (`docs/plan.md`, "The strongest objection").

This design keeps v0.3.0's guarantee that mail is never stranded under a dead name. It adds a
mailbox per session, which fixes problem 2, and a held connection instead of a poll, which fixes
problem 1.

## The model

- **Repo mailbox** `<machine>/<repo>`: the address every session in the repo derives today. It
  stays shared, with one cursor, as now.
- **Session mailbox** `<machine>/<repo>.<id8>`, where `<id8>` is the first 8 characters of the
  Claude Code session id. This is exactly today's fallback name (read:
  `src/hook.rs:fallback_address`), so the name is familiar. The session id is a UUID, so the 8
  characters are hex.
- **Every session reads both** its own mailbox and its repo mailbox. Mail for one session goes to
  its session address. Mail for "whoever works in this repo" goes to the repo address.
- **A session's footer names its session address**, so replies come back to the session that
  asked (D68 (a)).
- **Pinned addresses are unchanged.** A pin (`agent-msg-bus pin`, or `AMB_ADDRESS` from a launcher)
  wins over anything derived (read: `src/hook.rs:derive_address`, `apply_requested_address`). A
  pinned session uses its pin as its session mailbox and never drains (D70 (a)).
- **When a session is gone** (no live connection for the grace period), the broker files its
  unread mail into the repo mailbox and points the dead name at the repo mailbox. Nothing is
  stranded: the next session in the repo sees it.

Two sessions starting at once get different addresses, from different session ids, so there is no
claim race and no 409. The relay's local busy set (read: `src/relay.rs:sub`) and the broker's claim
(read: `src/server.rs:sub`, `Hub::claim`) still refuse a second socket on one address. Now that
happens only when two sessions share their first 8 id characters, as with today's fallback.

## Reading both mailboxes over one connection

Today a socket receives mail whose recipient matches any name the socket's mailbox answers to,
aliases included (read: the delivery code in `src/server.rs` after a send: `names_for`, then
`addr_matches`, then `Hub::deliver_to`). Patterns such as `machine-a/*` reach every live mailbox
they match through the same check.

What changes:

- **`/sub` takes `member_of=<repo address>`.** The hub keeps, per connection, the repo mailbox it
  belongs to. Delivery adds to its targets every live connection whose `member_of` is the
  message's resolved mailbox, so one message to the repo address is pushed down every live
  session's single socket in that repo.
- **Replay on connect** sends both backlogs: `pending_for(session)`, then `pending_for(repo)`
  (read: `src/store.rs:pending_for` resolves aliases to the owning mailbox and uses its cursor).
- **Each frame gains a `mailbox` field**, the mailbox it was delivered from, so the client acks
  the right cursor.
- **The broker knows a session's repo from `member_of`, not from `register`.** Today the
  SessionStart hook sends an empty repo to `/register` (read: `src/hook.rs`, the
  `client.register(&addr, …, "", …)` call). Registration should carry it too, for `peers`, but
  delivery must not depend on a registry row: `/sub` already creates provisional rows for
  addresses that never registered (read: `src/server.rs:sub`, `ensure_registered` and `promote`).
- **The relay passes `member_of` upstream.** Today `SubParams` has `addr`, `token` and `force`
  only (read: `src/server.rs:SubParams`; the relay's `sub` in `src/relay.rs`). Until the relay
  passes it, sessions behind it get only their own mailbox.

## The shared cursor on the repo mailbox

Unchanged in meaning: the first session to ack repo mail acks it for all. That is right for a
shared mailbox, and it is what sessions do today.

What is new: when the repo cursor moves, the broker sends a small `cursor` frame
(`{mailbox, up_to}`) to every live member. Each member's band count then drops when another
session acks. A per-machine feed (`/pending/sub`) could not do that, because it reports only new
messages, never acks (read: `src/server.rs:pending_sub`, `drive_feed`, and `Hub::notify_feeds`,
whose one caller passes a stored message).

## The drain

### When

A session mailbox drains once it has had **no live socket for the grace period**:

- The clock starts when the broker drops the last socket on the address. That is either a close,
  or the stale-socket watchdog: a client silent for 150 s is treated as gone (read:
  `src/server.rs:client_is_stale`, `CLIENT_SILENCE_LIMIT`; pings every 30 s, `PING_INTERVAL`).
- The broker records the disconnect time as wall-clock UTC in the store, so a broker restart
  does not reset the clock.
- A broker task checks once a minute against the wall clock, as held timers already do (read:
  `src/server.rs`, the timer task: "against the wall clock, so a machine that slept … still fires
  what is due").
- It never uses `Instant`, which keeps counting through a suspend on the Windows clients
  (`docs/plan.md`, "`Instant` keeps counting while the machine is suspended"). The drain runs on
  the broker, so it is the broker's clock that matters.

A session that is only asleep (a laptop in Modern Standby, a relay restart, a network blip) comes
back within the grace period and keeps its mail. The grace is 30 minutes (D66 (b)).

### How: not `migrate`

`migrate` cannot be reused as it is. It writes an alias and then sets the successor's cursor to
the **minimum** of the two cursors (read: `src/store.rs:Store::migrate`). A session's cursor is
usually behind the repo cursor, so a drain by `migrate` would move the repo cursor back and replay
the repo mailbox's whole acked history to every session in the repo.

The drain instead, in one store transaction:

1. **Re-files** each unread message of the session mailbox (`pending_for(session)`) as a new
   message to the repo address. It gets a new id, so it sorts after the repo cursor and is unread
   there. It keeps the original sender, kind, subject, body, `reply_to` and `signed_by`. The
   signature was verified when the original was stored, and the broker made the copy. It gains
   `drained_from` (the session address) and `original_id`.
2. **Moves the session cursor past** those messages, so they are not pending in two places.
3. **Writes an alias** from the session address to the repo address. Mail sent to the dead name
   later resolves to the repo mailbox (read: `src/store.rs:mailbox_of`; `pending_for` resolves
   through it), and a live member is pushed it through `names_for`.
4. **Notifies the per-machine feeds** for the re-filed messages, as for any new message, so a
   launcher that reopens sessions with waiting mail sees the repo mailbox's new mail.

### The cases

- **The session returns after a drain.** Its `/sub` finds the alias. The broker removes the alias
  and the session takes its name back. The re-filed copies stay in the repo mailbox (D67 (a)).
  Reading that mailbox is not enough: another session may have acked a copy, and maybe acted on
  it, while this one was away, and the shared cursor then hides it. So the broker tells the
  returning session what was drained (next section).

### Telling a returning session what was drained

Alon, 13 Dec 2026, on D67: a session that comes back must know to look, because another session
may already have seen its mail and acted on it.

- **Who handled a copy is recorded.** `/ack` gains an optional `by` (the acking session's own
  address; the CLI and mod send it). When an ack on the repo mailbox passes a copy that has
  `drained_from`, the store sets `handled_by` and `handled_at` on that copy. Today an ack records
  only a cursor, so without this nobody could say which session took it (read: the
  stored-mail-shows-senders-not-readers note in the token-binding work).
- **On take-back, the broker sends the returning session a `drained` notice.** It is an ordinary
  stored message of kind `drained` from `broker/drain` to the session address, like `receipt`
  notices from `broker/receipt`, so it survives a restart and is acked like any message. Its body
  lists each copy drained from this session: original id, copy id, sender, kind, subject, and
  either `unread` or `handled by <address> at <time>`. No message bodies.
- **The full copies stay readable.** `read <session address> --drained` lists every copy with
  `drained_from` = that address, acked or not, with `handled_by`, from the stored log.
- **The session that handled one knows it was not its own.** `read` shows `drained from <address>`
  on a copy, so it can reply, or leave a note for the addressee, instead of silently taking over.
- **No notice if nothing was drained**, and none for a session that never returns: its mail is the
  repo's, which is the point of the drain.
- **Mail arrives for an already-drained address.** It resolves to the repo mailbox through the
  alias, from the moment it is stored.
- **Two sessions start at once.** Different session ids mean different addresses, so nothing
  collides. Both join the same repo mailbox.
- **The relay restarts.** Every session behind it loses its upstream socket at once, and `watch`
  reconnects with backoff (read: `src/relay.rs`, the comments on the busy set and backoff). That is
  shorter than the grace period, so nothing drains. A relay that stays down longer than the grace
  period drains every session behind it. The mail is then in the repo mailboxes, where those same
  sessions find it when the relay returns.
- **Withdraw, replace and status of a drained original.** A sender holds the original id. So
  `withdraw`, `send --replaces` and `status` must follow `original_id` to the copy (inferred
  requirement; today they look up the id they are given, read: `src/server.rs:withdraw`,
  `replace`, `status`).
- **A sub-session started with `AMB_ADDRESS`** is pinned (read: `src/hook.rs:apply_requested_address`)
  and behaves as any pinned session.

## What the mod changes

- **One held `watch` process per session replaces the 60 s poll.** It runs
  `agent-msg-bus watch <session address> --member-of <repo address>`. The mod's watch path
  already spawns and restarts a watch (read: `register.tsx:startWatch`, `watchOnce`, a 30 s
  restart), and it keeps a read every 5 minutes as a check on the watch (`WATCH_CHECK_MS`). New
  connections per session fall from one a minute to one at start, one every 5 minutes, and one
  per reconnect. About 2 MB resident per watch process (measured, 13 Dec 2026).
- **The band shows both mailboxes**: the session's own count, and the repo's count labelled as
  shared. A `cursor` frame updates the shared count when another session acks.
- **Waking**: own mail wakes as today (`wakeKinds`, the warm/cold rule in `register.tsx`). For
  repo mail, the broker marks one live member to wake (D69 (c)); a `drained` notice wakes the returning session (D72 (a)).
- **`identify`** (read: `register.tsx:identify`, via `whoami --json`) returns both addresses.
  `whoami --json` gains `repo_address` (inferred shape; `tests/json_output.rs` pins the JSON and
  must be extended first).

## Compatibility and rollout

- **This changes how addresses are derived, so it is a minor bump: 0.5.0** (CHANGELOG, version
  rules: "a change to how addresses are derived").
- **A new client against an old broker:** the broker ignores `member_of` (`SubParams` has no such
  field, and unknown query fields are not refused: inferred from serde's default; to test). A
  session would then get only its own mailbox and never see repo mail, which is silent loss. So
  the client checks the broker's version from `/health` and keeps today's behaviour (session
  address = repo address) below 0.5.0.
- **An old client against a new broker:** it derives the repo address and reads it directly, as
  today. It is still a reader of the repo mailbox, and mixed sessions in one repo interoperate,
  because the repo mailbox does not change.
- **Deployed clients:**
  - the Windows workstation: its sessions, the mod and its relay. The relay must pass
    `member_of`, so restarting it is a decision for that machine's admin;
  - the laptop: sessions and the mod;
  - the mail-bridge container: sends only, so it needs no change unless it reads a mailbox;
  - the agent container: its sessions.
- **The workstation's session reopening** (its admin session's wake service) reads queued mail
  from the per-machine feed and reopens sessions that have it. With this design:
  - mail to a live session's own address needs no reopen;
  - mail to a repo mailbox with no live member does;
  - re-filed mail arrives as new repo-mailbox mail.
  The wake service must key on "repo mailbox, no live member" and not on session addresses. That
  change belongs to the workstation's admin session.

## Increments

Each one ships alone and is tested alone.

1. **Broker: membership.** `/sub?member_of=`, fan-out to members, replay of both backlogs, the
   `mailbox` field on frames, and `cursor` frames. Additive: sessions on the repo address can be
   members of themselves. A patch release.
2. **Broker: drain.** A disconnect timestamp, the sweep, re-filing, the alias, take-back on
   return, `original_id` for withdraw, replace and status, `handled_by` on acked copies, and the
   `drained` notice on take-back. Behind `serve --drain-after <dur>`,
   off by default. A patch release.
3. **Client and hook: session addresses.** Derivation of `<repo>.<id8>`, `watch --member-of`,
   `register` with the repo, read and ack across both mailboxes, footers, and the broker-version
   gate. **0.5.0.**
4. **Relay:** passes `member_of` upstream.
5. **Mod:** the held watch as the default, the two counts, and waking.
6. **Turn the drain on** at the broker, once every session-holding client is 0.5.0.

## Tests to write first

- Store: a drain re-files exactly the unread messages, with new ids after the repo cursor, and
  keeps `signed_by`. The repo cursor never moves back: a regression test for the `migrate`
  min-cursor replay.
- Store: mail to a drained address lands in the repo mailbox. A returning session takes its name
  back, and the re-filed copies stay where they are.
- Store: an ack with `by` that passes a drained copy sets `handled_by` and `handled_at`; one
  without `by` sets neither, and nothing else changes.
- Server: a session that returns after a drain receives one `drained` notice listing each copy as
  unread or handled by whom; a session with nothing drained receives none.
- Server: one message to the repo address reaches every live member's socket. Replay on connect
  carries both backlogs, each frame naming its mailbox.
- Server: an ack on the repo mailbox sends a `cursor` frame to every other live member.
- Server: a socket that goes stale starts the grace clock, and a reconnect inside the grace stops
  it. A broker restart keeps the clock (wall time from the store).
- Server: `withdraw` and `status` on an original id follow to its drained copy.
- Client: below broker 0.5.0 the session address is the repo address (the version gate).
- JSON: `whoami --json` adds `repo_address`. Existing fields are unchanged
  (`tests/json_output.rs`).
- Mod: two counts on the band; the shared count drops on a `cursor` frame; no poll timer in the
  default mode.

## Risks

- **Silent loss if repo fan-out fails** (an old broker, or a relay that drops `member_of`). The
  version gate covers the broker. The relay needs the same check through its `/health`.
- **Duplicate work** if every live session wakes for one repo request (avoided by D69 (c): one member wakes).
- **Message ids change on drain.** A reply that cites the original id must still resolve. Keep
  `original_id`, and show it in `read`.
- **A crashed session and an asleep one look alike** to the broker until the grace period ends.
  A grace that is too short moves a sleeping laptop session's mail into a mailbox its other
  (also sleeping) sessions read. A grace that is too long leaves a dead session's mail unseen for
  that long.
- **Broker load:** one held socket per live session, instead of a new connection per minute.
  Inferred to be smaller in total, not measured on the broker.

## Decisions

Decided by Alon on 13 Dec 2026, with the D65 (e) choice of this design.

- **D66 (b): grace 30 minutes**, settable with `serve --drain-after <dur>`. Covers relay restarts
  and short sleeps; a dead session's mail waits up to 30 minutes plus the 150 s stale limit.
- **D67 (a): a returning session's drained mail stays in the repo mailbox.** With it, the returning
  session is told what was drained and who handled it (see *Telling a returning session what was
  drained*), because another session may have acked and acted on it in the meantime.
- **D68 (a): footers carry the session address only** (`bus: <session address>`). Replies reach the
  session, and drain to the repo if it is gone.
- **D69 (c): repo mail wakes one member.** The broker marks one live member per message (for
  example the longest-connected) with `wake: true`; the others show it on the band.
- **D70 (a): pinned addresses never drain.** A pinned address with unread mail and no live socket
  is listed by `peers`.
- **D71 (a): roll out in steps**: broker increments 1 and 2 with the drain off, then this
  workstation's clients, mod and relay, then the drain on, then the laptop and the containers.
  Each step can be rolled back alone.

- **D72 (a): the `drained` notice wakes the returning session**: the mod treats kind `drained` as a
  wake kind by default, because another session may already have acted on that mail.

## Increment 3: what was chosen where the design left it open

Built in the 0.5.0 address-derivation change (`CHANGELOG.md`, Unreleased). The choices:

- **Fallback.** A derived session address has none: two sessions never derive the same one, so there
  is no 409 to recover from. The repo-address-first-then-fallback logic stays, unchanged, for the
  repo address (a client below the gate, a session id that is not 8 hex digits), and is gone for a
  session address. A pin has none either, as before.
- **A pin is not a member.** A pinned session reads its pin only and never joins the repo mailbox
  (D70 (a)); `whoami --json` says `member_of: null` for it.
- **The gate** is one constant, `hook::SESSION_ADDRESS_MIN_BROKER`, read from `/health` by the hook,
  `whoami`, the CLI's `read` and `ack` of a session-shaped name, and the relay. Unreachable counts as
  closed for the client (today's behaviour) and as open for the relay (the connect then fails the
  ordinary way). Until the version in `Cargo.toml` reaches the constant, no real broker opens it.
- **Wake (D69 (c)).** The member that has been connected longest (lowest connection id) among those
  pushed the message as repo-mailbox mail; `wake: true` on its frame only.
- **`read`/`ack` cover both** by merging two ordinary reads in the client, so the broker's `/messages`
  and `/ack` are unchanged. `ack` moves the repo cursor only as far as the newest unread repo message
  at or before the id.
- **The relay refuses a membership below the gate.** So until the broker reports 0.5.0 (on `main`,
  until the release commit), no `--member-of` subscription connects through a relay, whatever the
  broker could do. `watch`'s default membership is dropped on a broker that reports itself below the
  gate, so the old fallback name `<repo>.<8 hex>` still connects.
- **Never-subscribed sessions (closed by the follow-up below).** A session address that only polls with `read` is never subscribed,
  so it has no drain clock: if it ends with mail unread, that mail waits under its own name and no
  later session reads it. This is v0.3.0's stranding again for sessions that do not run `watch`,
  which the standing decision (do not arm a watch) makes the default until the mod's held watch
  (increment 5) subscribes every session.
- **`ack`'s `by` defaulted to the address given (changed in the follow-up below)**, so `ack <repo address> <id>` records the repo
  address as the handler of a drained copy; pass `--by <session address>` for that.
- **The hook gated on the broker only (closed by the follow-up below).** A relay that predates `member_of` passing drops it without
  a word (the design's "relay that drops `member_of`" risk); the hook cannot see that.
- **Left for later.** The hook does not register the repo address itself (a fourth broker call would
  not fit the hook's deadline budget); the broker registers it when a member subscribes.


### Increment 3, follow-up: the relay in the gate, read-only drains, `ack --by`

- **The gate covers the relay.** The client opens the gate only if the broker and the relay (when it
  answers `/health`) are both at or above `SESSION_ADDRESS_MIN_BROKER`. A relay that cannot be reached
  is not in use and does not close it. A relay with no version closes it.
- **The drain clock is the last activity.** `register` with the repo's name makes a session address
  drainable; register, `/messages`, `/ack`, and `/sub` open and close each stamp `disconnected_at`
  (wall clock), unless a socket is live. This closes the gap noted above for sessions that never
  subscribe. The clock moves only on those events, so a session that reads once and is then silent
  drains `--drain-after` after that read.
- **`ack` defaults `--by` to the caller's session address**, falling back to the address argument.

## Increment 5: what was chosen in the mod

- **`mode` is `auto | poll | watch`, default `auto`.** `auto` holds the session watch when `whoami
  --json` gives a `member_of` (the gate is open and the session is not pinned), and polls as before
  when not. `poll` and `watch` mean what they meant. A closed-gate session is never switched to
  watch mode on the repo address (D65's discussion rejected it).
- **The gate is read once the address is found.** A broker upgraded under a running session is picked
  up at the next session or reload; the mod never changes its address mid-run.
- **One timer, chosen per tick:** 5 minutes while a watch is held, `intervalSeconds` otherwise, so a
  session whose `whoami` only answers later still ends up with no poll timer.
- **Band:** `bus: <own> unread for <session address>`, then ` · <n> shared in <repo address>`; with
  only shared mail, `bus: <n> shared unread in <repo address>`. A header from the repo mailbox is
  marked `(shared)`.
- **Shared count:** counted from the listing when all of it was listed; else the total less the
  session's own mailbox, counted by `read --no-repo --limit 0`. A `cursor` frame removes the listed
  shared mail it passes, or starts a read when some was not listed.
- **Waking:** the mod remembers the ids of repo-mailbox frames that carried `wake: true`, in memory
  only, and wakes for repo mail only if its id is there. A reload forgets them; that errs towards not
  waking. `drained` is in the default `wakeKinds`.
- **A member stays one.** A `whoami` answer that reads closed with no pin (the gate counts an
  unreachable broker as closed) is ignored once the session is a member; a watch that ends is
  restarted only while a watch is still held, always as a member. A wake flag is pruned only if it
  was already known when the read that prunes it began.

