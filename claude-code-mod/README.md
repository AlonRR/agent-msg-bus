# agent-msg-bus-inbox — waiting bus mail above the prompt, and a wake when it matters

A Claude Code mod that shows how much agent-msg-bus mail is waiting for the session it runs in. The
count goes to a row above the prompt, and a toast appears when the count rises. Click the row to
list what is unread; click a header to read that message. Showing costs no model turn.

**A new message of a waking kind wakes the session** (0.3.0 on): `request`, `blocking`, `timer`,
`job` and (0.5.0) `drained` by default. The mod starts one turn with a pointer to the message, never its body, and
the session reads and acks it itself. Mail that arrives while the session's own turn is running
wakes nothing yet (0.3.1 on): when the turn ends the mod reads again and wakes only for what is
still unread, so mail the turn read and acked does not start another turn.

**After you interrupt a turn, nothing wakes the session until something else starts one** (0.5.1 on).
Claude Code itself drops a plugin's prompt until you send input, and the mod does not push past that.
The mail shows in the band, and the mod wakes for whatever is still unread when the next turn ends.
Until 0.5.0 such mail counted as woken for and was never tried again.

**A warm session is woken for any unread mail, `fyi` included** (0.4.0 on, option
`wakeAllWithinMinutes`, 50 by default, 0 = off). Warm means the session's last turn ended less than
that many minutes ago, so its prompt cache is still alive. A cold session, idle longer or with no
turn finished yet, is woken only for `wakeKinds`; the rest only shows, and the person sees it on
their next turn. The rule is the shared one in the mod-ux repo, `docs/turn-starts.md`, heading
"When a mod may start a turn". What it adds to the wake:

- **An `fyi`-only wake happens at most once per 10 minutes per session.** An `fyi` that arrives
  inside the 10 minutes is not dropped and not marked woken: it waits, and goes out together with
  the next wake. A timer is set for the end of the 10 minutes, so it does go out if the session is
  still warm then. A wake that includes a non-`fyi` message is not limited, and carries any
  `fyi` that was waiting. This is what stops two warm sessions trading `fyi` from keeping each
  other awake.
- **An `fyi` whose subject starts with "Re" never wakes.** Precisely: after trimming, the subject
  matches `/^re\b/i`, so `Re:`, `RE `, `re:x` and a bare `Re` do, and `Reply` and `Release` do
  not. It still shows in the band.
- **Each message wakes at most once**, across reloads and restarts (the `woken` record below). The
  time the last turn ended and the time of the last `fyi` wake are kept in the plugin's store too,
  per session id.
- **Never in a `-p` run or an SDK host**, warm or not, any kind.
- **A warm wake is logged**, one line each (see "The warm-wake log").

```
bus: 2 unread for machine-a/repo · show
bus: 2 unread for machine-a/repo · newest: [request] machine-b/other: please check   (toast)
```

After a click on the row, and then on the second header:

```
bus: 2 unread for machine-a/repo · hide
   1h  machine-a/peer  subject 1
   5m  machine-b/other  [request] please check
      20261014T12000002-000000002 · sent 2026-10-14T12:55:00.000Z
      The body, every line of it, up to 20,000 characters.
```

Status: the count has been in use since 15 Oct 2026, released with agent-msg-bus 0.4.27, in the
status line. The clickable row is new in 0.2.0 of the mod, and the wake in 0.3.0; both were checked
on a real terminal on 15 Nov 2026. See *What has been checked* below.

## Why

A session without a `Monitor` watch sees bus mail only when it starts, or when it thinks to read.
Keeping a watch costs a model turn every 30 minutes, because Monitor expires it and the expiry
notice starts a turn (measured 15 Sep 2026; see `docs/plan.md`). The mod reads the inbox from
outside the model, which costs no turns at all.

## What it does

1. At session start it runs `agent-msg-bus whoami --json`, with the session's id in
   `CLAUDE_CODE_SESSION_ID`, and reads mail from the `inbox` field. It never derives an address
   itself, so pins and fallbacks work the way the CLI says they do.
2. It runs `agent-msg-bus read <inbox> --unread --json` once at start and then on a timer. That
   read changes nothing on the broker: no cursor moves and no registration is written.
3. It shows the count in a row above the prompt, and removes the row at 0. It toasts when the
   count rises: the count, plus the newest message's kind, sender and subject when all of them were
   read.
4. A click on the row lists up to 20 unread headers, oldest first: age, sender, kind (when not
   `fyi`) and subject. A click on a header opens that message under it: its id, when it was sent,
   and its body, up to 20,000 characters, with a line saying how many more there are and the
   `read` command that shows them. A second click closes it, and the row's own click folds the
   list. An acked message leaves the list at the next read, and an emptied inbox folds it.
5. After the session runs the bus CLI in Bash or PowerShell, it reads again at once, so an `ack`
   clears the count without waiting for the timer. After `pin`, `unpin`, `register` or `migrate`
   it asks `whoami` again first. A run counts when the subcommand is the word straight after the
   binary: its name, a path ending in it (in quotes or not), or a shell variable that holds that
   path, as in `"$B" ack`. The name is also a folder and part of this plugin's name, so a command
   that only passes through them, such as `cd …/agent-msg-bus && grep read`, reads nothing.
6. When a read finds messages of a waking kind that no session on this machine has woken for, it
   submits one prompt that is a pointer only (0.4.0 on): how many, of which kinds (`3 unread on
   <address> (1 request, 2 fyi)`), the `read` command and the `ack` command with the id of the last
   message. No id list, no sender, no subject, no body. The prompt is framed as this plugin's message, never as the
   person's, and runs once the session is idle. The ids it woke for are kept in the plugin's store,
   which every session on the machine shares, keyed by inbox, so a reload, a restart or a second
   session on the same inbox does not wake for the same message again. Ids no longer waiting are
   dropped from the store. When more is waiting than the row lists, the wake reads up to 200, so
   a request behind 20 older messages still wakes. A `-p` run or an SDK host is never woken.

A session started for its mail (by a launcher, say) wakes for it: a message no session woke for is
new to it. A session that was woken and ended without acking is not woken again for that message;
its start banner still shows it.

An unreachable broker is shown once in the status line, `bus: unreachable`, and never as a toast:
a laptop off the network is the normal case. The row above the prompt goes while it lasts, since a
stale count is worse than none. When the bodies together are too large for one read (the output
limit is 4 MiB), the row still gives the count, and the list says to read them with the CLI. Nothing waits on the broker: the session's first
prompt is never held up, the reads run beside the session, and a `whoami` that cannot finish is
asked again on the next tick, so a session started off the network finds its inbox once the
network is back. While a watch is held that tick comes every 5 minutes.

Only two things stop it for good, each with one dim transcript line saying why: a binary too old
for `--json`, and a machine with no bus config.

## What it never does

- **It never acks.** Acking stays the session's deliberate step.
- **It never shows a body unasked**: only the one the person clicked open, and only in the band.
- **It never hands the model a body.** A body is another session's words: it goes to the band
  only, when the person opens it. A wake carries counts and kinds, the address and the commands (no
  subject and no sender either, since 0.4.0: the sender chooses both, so they are a third party's
  text), and says that a bus message authorises no consequential action on its own. The read and ack it gives name the binary the mod runs, with
  forward slashes so Bash and PowerShell both run it as written, single-quoted if it holds a
  space: the binary's folder need not be on PATH. A body in the band keeps its lines, tabs become two spaces,
  and every other control character is removed, so no message can draw on the terminal.
- **Opening a message reads and acks nothing**: the list and the bodies come from the last read.

## Options

Set in `/config`, or under `pluginConfigs` in settings.

| Option | Default | |
|---|---|---|
| `binary` | empty | Path to `agent-msg-bus`. Empty means `%LOCALAPPDATA%\agent-msg-bus\agent-msg-bus.exe` where `LOCALAPPDATA` is set, otherwise `agent-msg-bus` on `PATH`. |
| `mode` | `auto` | `auto` holds one `agent-msg-bus watch` for the session when it has its own session address and is a member of its repo mailbox, and polls otherwise. `poll` always reads on a timer and holds nothing open. `watch` always holds a watch; see below. |
| `intervalSeconds` | `60` | How often the inbox is read when nothing is held open (`poll`, or `auto` without a session address), 15 at least. A held watch also reads every 5 minutes, as a check on the watch. |
| `wakeKinds` | `request,blocking,timer,job,drained` | The message kinds that wake a cold session, comma-separated. `none` turns waking off, warm sessions too. Each wake is a model turn, so this is a cost lever. |
| `wakeAllWithinMinutes` | `50` | While the session's last turn ended less than this many minutes ago, unread mail of any kind, `fyi` included, wakes it (at most one `fyi`-only wake per 10 minutes, never for a "Re" subject). `0` turns this off: only `wakeKinds` wake. |

### The warm-wake log

A wake that happened only because of the window (at least one message in it is not a `wakeKinds`
one) appends one line to `warm-wakes.jsonl`, so what the rule costs can be counted. A cold wake,
and a warm wake for `wakeKinds` messages alone, write nothing. One file per machine; the `session`
field tells the sessions apart. JSON Lines, one object per line:

```
{"v":1,"ts":"2026-10-14T13:06:00.000Z","session":"0123abcd-0000-0000-0000-000000000000","addr":"machine-a/repo","idle_min":6,"kinds":{"fyi":1,"request":1},"count":2}
```

`v` is the format version, `ts` the UTC time of the wake, `idle_min` the minutes since the last
turn ended (one decimal), `kinds` the count per kind in the wake (keys sorted), `count` the total.
Keys are only ever added to, with `v` raised if a meaning changes.

Where the file is, one per machine: `plugins/data/agent-msg-bus-inbox/warm-wakes.jsonl` under the
Claude Code configuration folder (`CLAUDE_CONFIG_DIR`, else `.claude` under the user's home folder,
`USERPROFILE` or `HOME`). It is deliberately not the engine's own data folder for the installed
plugin: removing the marketplace, which is how the mod is reinstalled, clears that folder, and a
reader would have to ask the engine for its name. If no folder can be named, nothing is logged.
The plugin API has no append, so each line is written by reading the file and writing it back
whole; the file keeps the last 1000 lines. Two sessions logging in the same moment may lose a
line. A log that cannot be written is skipped quietly: the wake still happens.

### Session addresses, the held watch and the two mailboxes (0.5.0)

With a broker and relay at 0.5.0 or later, `whoami --json` names a session address
(`<machine>/<repo>.<8 hex>`) and the repo mailbox the session is a member of (`member_of`). That is
the gate being open. The mod then holds one watch,
`agent-msg-bus watch <session address> --member-of <repo address>`, and polls nothing: a message, or
a cursor move by another session, arrives as a line on the watch. The 5-minute check read and the
restart after 30 seconds when the watch ends are kept. This replaces about one connection a minute
per session with one at start, one every 5 minutes and one per reconnect. The held watch is also
what keeps the session's own unread mail from stranding: the broker moves it into the repo mailbox
once the session has been gone for the grace period.

**What `mode` means.** `auto` (new, the default) holds the session watch when the gate is open and
polls every `intervalSeconds` otherwise, exactly as 0.4 did: a pin, a broker or relay below 0.5.0, or
no session id all leave the gate closed. `auto` never watches the repo address alone. `poll` and
`watch` keep their 0.4 meaning: `poll` never holds a watch, even with the gate open (it then reads
the session address, both mailboxes, on the timer; each read counts as activity for the broker's
drain clock); `watch` always holds one, as a member with the gate open and on the address as
before (with its fallback name) with it closed. Whether the gate is open is read once the mod finds
the address, at session start or at the first `whoami` that answers; a broker upgraded under a
running session is picked up at the next session or reload, so the session never changes address
mid-run. For the same reason a later `whoami` that answers closed with no pin behind it (a broker or
relay that could not be asked counts as closed) is ignored once the session is a member, and a watch
that ends is restarted as a member, never on the repo address; a pin ends the watch for good.

**The band** shows one row, the session's own count first and the repo mailbox's after it, labelled
shared. A row with no mail is not drawn; with the gate closed the row is the 0.4 text.

```
bus: 2 unread for machine-a/repo.0123abcd
bus: 3 shared unread in machine-a/repo
bus: 2 unread for machine-a/repo.0123abcd · 3 shared in machine-a/repo
```

The list marks each repo-mailbox header `(shared)`. The repo mailbox has one cursor for all its
members, so when another session acks it the broker sends a `cursor` frame
(`{"frame":"cursor","mailbox":…,"up_to":…}`) and the shared count drops by the messages it passes,
with no read. If some shared mail was never listed (more than 20 unread), the count cannot be
lowered from here and the frame starts a read instead. The shared count is the total less the
session's own, counted apart, when not everything fits the list.

**Waking.** The session's own mail wakes as before (`wakeKinds`, the warm window, the `fyi` limit).
Repo-mailbox mail wakes only when its frame carries `"wake": true`, which the broker puts on one
member's frame per message (the one connected longest); on every other member's band it is shown and
nothing more. A flag the mod did not see, such as mail that was already waiting at start or the
frame of a session reloaded since, wakes nothing. `drained`, the notice that this session's mail was
moved to the repo mailbox while it was away, is a wake kind by default, because another session may
already have acted on that mail. A repo message must pass the same rules as any other (`wakeKinds`
or the warm window, the `fyi` limit) as well as carry the flag. With `mode` `poll` no frames arrive,
so repo mail never wakes.

⚠️ **`watch` mode subscribes the session's address.** That is a real change in how the session sits
on the bus. The session shows as live in `peers`. A second session in the same repo binds its own
fallback address, as the CLI intends. `migrate` answers 409 while the watch is held. After an
`update`, the watch runs the old build until the mod reloads. A watch that ends is shown in the
status line and started again after 30 seconds; `watch` reconnects by itself, so it ends only when
it gives up or is stopped.

## Needs

- agent-msg-bus **0.4.27 or later** on the machine, for `whoami --json` and `read --unread --json`.
- A bus config (`~/.agent-msg-bus/config.json`), as for any session that uses the bus.
- A broker at 0.4.23 or later, for `--unread`.
- Where the client's `read --unread --json` gives no `ts` or `body`, the list shows no age and an
  opened message says `(no body)`.

The row is drawn where Claude Code has a band above the prompt: the terminal, the desktop app and
mobile. VS Code has none, so there only the toast shows. A survey holding the band, or the band
collapsed (ctrl+x ctrl+a), hides the row for as long as it lasts.

## Install

On the machine the sessions run on, from the repository's git URL pinned to a release tag:

```bash
claude plugin marketplace add git@<git-host>:<owner>/agent-msg-bus.git#v0.4.27
claude plugin install agent-msg-bus-inbox@agent-msg-bus
```

The tag goes after `#`. `claude plugin marketplace list` shows the pin as `@v0.4.27`, but `@` in
the add command is taken as part of the repository name and the clone fails. Claude Code clones
the tag into its own folder, so no working clone is shared with the sessions, and an edit in
progress never reaches them. Every session started after the install loads the mod. A session
that is already open loads it on `/reload-plugins`.

`install` reports the four options above as "not yet set". That is expected: an option left
unset takes its default.

A folder works as the source too (`claude plugin marketplace add <path to a clone>`), but then
every session runs whatever the folder holds, uncommitted edits included. To try the mod in one
session only: `claude --plugin-dir <path to the clone>/claude-code-mod`.

## Following the latest release (auto-update)

A machine set up as above stays on the tag it was installed from. To have Claude Code **follow the
latest release** instead, the marketplace is added from the **`release` branch**, which the release
workflow moves (fast-forward only) to each release tag, and the marketplace's auto-update is
turned on. What Claude Code does, from its plugin documentation: auto-update is **off by default** and
`marketplace.json` has no field to turn it on; a user turns it on under **Marketplaces** in `/plugin`
(or an administrator sets `"autoUpdate": true` on the marketplace's `extraKnownMarketplaces` entry in
managed settings). A plugin's new copy is taken **only when its computed version changes**, and that
version is the `version` in `plugin.json` (this mod's `0.5.1`), so **every change to the mod must
bump `version` in `.claude-plugin/plugin.json`**, or machines keep their cached copy. Without
auto-update, `claude plugin marketplace update agent-msg-bus` then
`claude plugin update agent-msg-bus-inbox@agent-msg-bus` does it by hand.

Per machine, switching from a tag pin (`#v0.4.43`) to following releases, run by the machine's owner
(these change `~/.claude`):

```bash
claude plugin marketplace list                    # note the pin, e.g. agent-msg-bus @v0.4.43
claude plugin marketplace remove agent-msg-bus    # ALSO uninstalls the mod and clears its stored options
claude plugin marketplace add git@<git-host>:<owner>/agent-msg-bus.git#release
claude plugin install agent-msg-bus-inbox@agent-msg-bus
# re-enter any option that was not the default (binary, mode, wakeKinds, ...), then in a session:
#   /plugin  ->  Marketplaces  ->  agent-msg-bus  ->  turn on auto-update
```

The `release` branch exists on GitHub (made by `.github/workflows/release.yml`); on the self-hosted
Gitea it is moved by hand at each release (`git push origin vX.Y.Z^{commit}:refs/heads/release`,
CHANGELOG step 5), so a machine whose marketplace is on Gitea follows what was last pushed there.

## What has been checked

- `claude plugin validate`: passes.
- `claude plugin test` (0.5.1): 130 tests, the 127 of 0.5.0 unchanged and 3 added for a wake dropped
  after an interrupt.
- `claude plugin test` (0.5.0): 127 tests, the 107 of 0.4.1 unchanged and 20 added for the held watch, the
  two counts and the repo-mail wake; 14 of the 20 fail on the 0.4.1 module (the 6 that pass there describe
  what stays: polling with a closed gate or a pin, `poll` mode, `watch` mode with a closed gate, own-mail
  waking, the old band text). Not type-checked: no TypeScript in this environment.
- `claude plugin test` (0.4.0): 87 tests, against a stand-in for the CLI. The 27 added in 0.4.0 cover
  the warm window, the 10-minute limit and its timer, "Re" subjects, once-only wakes across a restart,
  non-interactive runs, the pointer-only text (marker strings in subject, body and sender) and the
  log; 20 of the first 84 failed on 0.3.2 (the 3 old wake tests changed to the pointer text among them).
  Before that, 60 tests. They cover finding the inbox, what
  is shown and when, the band and its clicks, the wake and its hold through a running turn, the
  timer, re-reading after a bus command, and watch mode. The 2 tests added in 0.3.2 for the path
  the wake names, and the band test changed with them, failed on 0.3.1. Of the 4 hold tests added in 0.3.1, the 2
  that expect a held wake failed on 0.3.0, and two defects seeded into 0.3.1 (no read at the
  turn's end; a subagent's turn holding the wake) each failed one. The 12 band tests (with the count assertions moved from the status line to the
  band) failed on 0.1.1: 15 of the 41 then written failed there, and all pass on 0.2.0. Of the 13
  wake tests, the 8 that expect a wake failed on 0.2.0; the 5 that expect none passed there too,
  as they should.
- 22 defects were seeded one at a time into 0.1.1; the tests caught all 22. Not repeated for 0.2.0.
- `tsc` with the API's own declarations: no errors.

- A live terminal session, 15 Oct 2026, with the mod loaded from a mods folder. A message arrived
  from another address, and the user saw the status line show `bus: 1 unread`. After a second
  message, the user reported the trial working; what was asked was the toast on a rising count
  and the line clearing after the session acked. The broker side was checked with
  `read --unread --json` each time. A message a session sent to itself never counted then, because
  that broker did not deliver a sender its own mail, so the trial used a second sender address.
- The install above, from the git URL pinned to `v0.4.27`, on the same machine.

- A session in the desktop app, 15 Oct 2026, with the mod installed as above: the user reported
  it working. So `$.process`, which the API marks "CLI only", does run there, for a session the
  desktop app runs on the same machine.

- A throwaway terminal session, 15 Nov 2026 (Claude Code 2.1.325, mod 0.3.0, 140 columns), run in a
  pseudo-terminal and read as text, with its own bus address and a second sender address:
  - a `request` drew the row (`bus: 1 unread for <addr> · show`) and a toast, and woke the session
    once with the pointer prompt, shown as "Prompt from the agent-msg-bus-inbox plugin". The woken
    session read and acked the message, and the row went;
  - an `fyi` drew the row and woke nothing;
  - a mouse click on the row listed the headers with their age (`13s  <sender>  <subject>`), a click
    on a header opened its id, sent time and every line of its body under it, and a click on the row
    folded the list again.

- The same kind of session, 17 Nov 2026 (Claude Code 2.1.326, mod 0.3.1, 140 columns), whose own
  turns sent the mail with the bus CLI, so the mod read it mid-turn:
  - a turn that sent a `request`, read it and acked it: no wake, in the 75 s after the turn;
  - a turn that sent a `request` and left it unread: one wake, right after the turn ended;
  - after that woken turn ended, a `request` sent from outside while the session was idle woke it
    14 s later, so the end of a turn the mod's own wake started releases the hold too.
  The terminal had the kitty keyboard protocol on: Enter reached the session only as `ESC [13u`,
  a plain carriage return typed nothing but a stray `u`.

Not checked yet:
- colours and fonts: the check above read the screen as text, not pixels.
- whether the band, the status line and toasts reach a session used over Remote Control. The API declares a
  longer text limit for remote surfaces, which suggests they draw it, but nobody has looked.

## Developing

```bash
claude plugin validate claude-code-mod
claude plugin test claude-code-mod
```

The tests stand in for the binary through the `process.run` and `process.spawn` events, and for
the clock with `mock.clock`. They never start the real CLI.

Never name a variable `h` in `hooks/register.tsx`: JSX compiles to calls of the global `h`, so a
callback parameter named `h` shadows it, and the band quietly draws nothing.

_Parts of this repository were drafted with the help of an LLM agent; reviewed and verified locally._
