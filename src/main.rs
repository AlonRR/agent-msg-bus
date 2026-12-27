//! One binary, both halves: `serve` runs the broker, everything else is the client a session calls.
//!
//! Single binary because it deploys to a CT and to three client machines, and two artefacts is two
//! things to keep in step. The old bus drifted precisely that way — two hand-synced copies of the
//! same scripts, kept aligned only by whoever remembered to copy one to the other.

use agent_msg_bus::client::Client;
use agent_msg_bus::outbox::{self, Attempt, Draft, Outbox};
use agent_msg_bus::identity::Recommend;
use agent_msg_bus::hub::{Auth, Binding, Hub};
use agent_msg_bus::server::{app, AppState};
use agent_msg_bus::store::Store;
use clap::{Parser, Subcommand};
use std::sync::{Arc, Mutex};

#[derive(Parser)]
// `version` takes the crate version from Cargo.toml, so `--version` and the release tag cannot
// drift apart without the tag being wrong. Several machines run their own copy of this binary and
// they are updated at different times; without this, "is the fix actually deployed over there?"
// could only be answered by hashing files.
#[command(
    name = "agent-msg-bus",
    version,
    about = "Push-delivery message bus for Claude Code sessions"
)]
struct Cli {
    /// Broker base URL for client commands. Env: AMB_URL
    #[arg(long, global = true, env = "AMB_URL", default_value = "http://127.0.0.1:9450")]
    url: String,

    /// Token for client commands. Env: AMB_TOKEN
    #[arg(long, global = true, env = "AMB_TOKEN", default_value = "")]
    token: String,

    /// PEM file of a private root to trust for an https:// broker, alongside the public roots.
    /// Env: AMB_CA_FILE. Falls back to `ca_file` in the config file.
    #[arg(long, global = true, env = "AMB_CA_FILE", default_value = "")]
    ca_file: String,

    /// Private key file (64 hex characters) to sign with: `send`, `send --replaces`, `withdraw` and
    /// held sends, reminders and `remind --cancel` are signed, so a broker that holds the matching public key for the
    /// `--from` address marks them verified. Env: AMB_SIGN_KEY. Make one with `key new`.
    #[arg(long, global = true, env = "AMB_SIGN_KEY", value_name = "FILE")]
    sign_key: Option<String>,

    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum OutboxCmd {
    /// Remove a held or refused message, by what `send` printed for it (`held-<key>`).
    Drop { id: String },
}

#[derive(Subcommand)]
enum KeyCmd {
    /// Make a private key for an address that must be believed, and print its PUBLIC key.
    ///
    /// Run it as the operating-system account that will sign, so the file is that account's alone:
    /// the proof is only as good as who can read the file. The public key (stdout) goes in the
    /// broker's `--keys` file by hand. Refuses to overwrite an existing file.
    New {
        #[arg(long)]
        out: String,
    },
    /// Print the public key of a private key file.
    Public { key: String },
}

/// What a `group request` asks for.
#[derive(Clone, Copy, clap::ValueEnum)]
enum RequestAction {
    /// Add this session's repo mailbox to a group.
    Join,
    /// Take this session's repo mailbox off a group.
    Leave,
    /// Add a recipient to a send list (a sender asks for itself).
    Add,
    /// Take a recipient off a send list.
    Remove,
}

/// The default database file, as `serve` has it.
const DEFAULT_DB: &str = "agent-msg-bus.db";

/// Groups and send lists. All but `request` work on the broker's database file, on the broker's
/// host, with the broker running or not; the running broker sees the change at once.
#[derive(Subcommand)]
enum GroupCmd {
    /// Put ENTRY on LIST: a member of a group (`group/home`: a repo address like machine-a/repo, or a
    /// pattern like machine-a/*, never a session address) or a recipient on a send list
    /// (`send/machine-a/repo`: an address or `group/<name>`). Done by the owner at the host.
    Add {
        list: String,
        entry: String,
        #[arg(long, default_value = DEFAULT_DB)]
        db: String,
    },
    /// Take ENTRY off LIST.
    Remove {
        list: String,
        entry: String,
        #[arg(long, default_value = DEFAULT_DB)]
        db: String,
    },
    /// Show the lists, or one list, with their entries.
    List {
        list: Option<String>,
        #[arg(long, default_value = DEFAULT_DB)]
        db: String,
    },
    /// Show the requests waiting for the owner (`--all`: the decided ones too), with the line
    /// `approve --expect` needs.
    Requests {
        #[arg(long)]
        all: bool,
        #[arg(long, default_value = DEFAULT_DB)]
        db: String,
    },
    /// Approve request ID: make its change and mark it approved, in one step. --expect must be the
    /// request's own line, `<list> <action> <entry>`, as read by the owner; a request that says
    /// something else is not approved and the command prints what it does say. The asker is sent the
    /// answer by the running broker.
    Approve {
        id: i64,
        #[arg(long)]
        expect: String,
        #[arg(long, default_value = DEFAULT_DB)]
        db: String,
    },
    /// Refuse request ID: mark it refused and change nothing else. The asker is sent the answer.
    Refuse {
        id: i64,
        #[arg(long, default_value = DEFAULT_DB)]
        db: String,
    },
    /// Ask the owner for a change to a list, over the broker: `join` or `leave` a group
    /// (`group request join group/home --reason "..."`, for this session's repo mailbox), or `add` or
    /// `remove` a recipient on the send list of the sender given with --from. Changes nothing until
    /// the owner approves it at the host.
    Request {
        action: RequestAction,
        list: String,
        /// For add and remove: the recipient. For join and leave, this session's repo mailbox.
        entry: Option<String>,
        /// Why, in your own words: shown to the owner as yours.
        #[arg(long, default_value = "")]
        reason: String,
        /// The address that asks. Default: this session's own address.
        #[arg(long)]
        from: Option<String>,
    },
}

#[derive(Subcommand)]
enum Cmd {
    /// Run the broker.
    Serve {
        #[arg(long, default_value = "127.0.0.1:9450")]
        listen: String,
        #[arg(long, default_value = "agent-msg-bus.db")]
        db: String,
        /// JSON file of {"machine": "token"}.
        #[arg(long)]
        tokens: Option<String>,
        /// Run with no authentication. Explicit only — a missing tokens file is a hard error, never
        /// a silent downgrade to open access.
        #[arg(long)]
        insecure_no_auth: bool,
        /// What to do when a token acts for another machine's address (sends under its name, acks,
        /// registers, migrates, forgets or subscribes to it). `warn` lets it through and tells the
        /// sender; `enforce` refuses it with a 403. A token's machine is its key in the tokens file.
        #[arg(long, value_enum, default_value = "warn")]
        token_binding: Binding,
        /// What to do when a token reads another machine's mail: `read` and timers of its mailboxes, and the
        /// other machines' part of `orphans` and `prune`. `warn` answers as before and writes a line
        /// to the broker's log; `enforce` refuses the read (403) and leaves that part out.
        #[arg(long, value_enum, default_value = "warn")]
        read_binding: Binding,
        /// Enforce the read limit for this machine's token, whatever --read-binding says. Repeatable.
        /// A machine with no token in the tokens file ends the start.
        #[arg(long, value_name = "MACHINE")]
        read_enforce: Vec<String>,
        /// JSON file of {"address": "<64 hex characters: that address's Ed25519 public key>"}. A
        /// request for an address listed here that carries a valid signature is stored marked
        /// `signed_by`. Read once, at start; no request can add or change a key. Absent: no address
        /// is keyed. See docs/signed-senders.md.
        #[arg(long)]
        keys: Option<String>,
        /// How often to sweep aged-out provisional registrations. 0 disables the sweeper.
        #[arg(long, default_value_t = 30)]
        sweep_minutes: u64,
        /// Provisional registrations older than this, with no live socket, are forgotten.
        #[arg(long, default_value_t = 6)]
        provisional_hours: i64,
        /// Drain a session's unread mail into its repo mailbox once it has had no live connection
        /// for this long: `30m`, `90s`, `2h`. Given with no value, 30m. Absent: nothing drains.
        ///
        /// Only a session address (`<repo>.<8 hex digits>`) that subscribed as a member of its repo
        /// mailbox drains; a pinned or repo address never does. The clock is wall time kept in the
        /// database, so a restart keeps it. See docs/session-mailboxes.md.
        #[arg(long, num_args = 0..=1, default_missing_value = "30m", value_name = "DURATION")]
        drain_after: Option<String>,
        /// Limit this machine's token to sending only to the recipients on its senders' lists (`group
        /// add send/<sender address> <recipient>`), and bind it to its own machine's addresses and
        /// mail whatever --token-binding and --read-binding say. A sender with no list reaches
        /// nobody. Repeatable. A machine with no token, or --insecure-no-auth, ends the start.
        #[arg(long, value_name = "MACHINE")]
        limit_sends: Vec<String>,
        /// Send the owner's session a message when a new list request arrives, to this address. Absent:
        /// requests are stored and nobody is told (`group requests` lists them).
        #[arg(long, value_name = "ADDRESS")]
        requests_to: Option<String>,
    },
    /// Broadcast groups and send lists. See `group --help` and docs/broadcast-groups.md.
    Group {
        #[command(subcommand)]
        cmd: GroupCmd,
    },
    /// Keys for signed senders. Run by a person, never by a session.
    Key {
        #[command(subcommand)]
        cmd: KeyCmd,
    },
    /// Claim an address.
    Register {
        addr: String,
        #[arg(long, default_value = "")]
        session_id: String,
        #[arg(long, default_value = "")]
        machine: String,
        #[arg(long, default_value = "")]
        repo: String,
        #[arg(long, default_value = "")]
        cwd: String,
        #[arg(long, default_value_t = 0)]
        pid: i64,
    },
    /// Send a message to another session.
    Send {
        #[arg(long)]
        from: String,
        #[arg(long)]
        to: String,
        #[arg(long, default_value = "fyi")]
        kind: String,
        #[arg(long)]
        subject: String,
        #[arg(long, default_value = "")]
        body: String,
        /// Read the body from a file, or from stdin with `-`.
        ///
        /// Prefer this for anything non-trivial. A body passed as a shell argument is interpolated
        /// by that shell first: backticks become command substitution in bash, and `$` expands in
        /// both bash and double-quoted PowerShell. The result is a body with silent holes in it —
        /// `send` still exits 0 and returns an id, so the sender sees success while the recipient
        /// reads prose that is fluent and wrong. Message bodies *about* shell commands are exactly
        /// the ones most likely to contain both characters.
        #[arg(long)]
        body_file: Option<String>,
        #[arg(long, default_value = "")]
        reply_to: String,
        /// Hold the message until this time, written with its zone: 2026-11-16T15:00:00Z or
        /// 2026-11-16T17:00:00+02:00. Prints the timer's id. Needs broker 0.4.37 or later.
        #[arg(long, conflicts_with = "in_")]
        at: Option<String>,
        /// Hold the message for this long (30s, 10m, 2h, 1d), counted on the broker's clock.
        #[arg(long = "in", id = "in_", value_name = "INTERVAL")]
        in_: Option<String>,
        /// Replace message <ID> instead of sending a new one: withdraw it and send this in one step.
        /// Only by the sender, only to the same recipient, only until the recipient has acked it
        /// (or one after it). Prints the new id. Needs a broker with `withdraw`.
        #[arg(long, value_name = "ID", conflicts_with_all = ["at", "in_"])]
        replaces: Option<String>,
        /// Ask for a delivery receipt: when the recipient acks past this message, the broker sends
        /// you one message of kind `receipt`. Not with --at/--in.
        #[arg(long, conflicts_with_all = ["at", "in_"])]
        receipt: bool,
        /// A key of your own for this send (1 to 200 characters), so it is safe to repeat: a second
        /// send with the same --from, key and content prints the first one's id and stores nothing.
        /// The same key with other content is refused. Fails on a broker without keys. Not with
        /// --at/--in or --replaces.
        #[arg(long, value_name = "KEY", conflicts_with_all = ["at", "in_", "replaces"])]
        key: Option<String>,
        /// Fail, with exit 1, when the broker cannot be reached, and save nothing. Without it a
        /// plain send is then held on this machine: exit 0, `held-<key>` on stdout.
        /// Env: AMB_NO_HOLD (1 or true), which an older client ignores, so a script can set it.
        #[arg(long, env = "AMB_NO_HOLD", value_parser = clap::builder::BoolishValueParser::new())]
        no_hold: bool,
    },
    /// Take back a message its recipient has not acked, so it is never delivered.
    ///
    /// Only by the address that sent it (`--from`), and only until the recipient's mailbox has acked
    /// it or a later message: after that they may have acted on it, and this is refused with
    /// "already acked". The message stays in `read`'s log, marked WITHDRAWN. Withdrawing twice is
    /// the same as once. Needs a broker with `withdraw`.
    Withdraw {
        id: String,
        #[arg(long)]
        from: String,
    },
    /// Where a message you sent stands: unread, acked, withdrawn, or replaced (with the new id).
    ///
    /// Only the address that sent it (`--from`) can ask. `--json` prints {id, state, replaced_by?}.
    Status {
        id: String,
        #[arg(long)]
        from: String,
        #[arg(long)]
        json: bool,
    },
    /// Set a reminder: a message of kind `timer` to ADDR, from ADDR, delivered at a time. The one
    /// message an address is ever delivered from itself. Needs broker 0.4.37 or later.
    ///
    /// `remind <me> --in 2h --subject "check the scraper"`; `--list` shows the timers ADDR set or
    /// is waiting for; `--cancel <id>` drops one it set. A timer is not mail until it is due, so it
    /// cannot be acked before then.
    #[command(group(clap::ArgGroup::new("what").args(["at", "in_", "list", "cancel"]).required(true)))]
    Remind {
        addr: String,
        #[arg(long)]
        at: Option<String>,
        #[arg(long = "in", id = "in_", value_name = "INTERVAL")]
        in_: Option<String>,
        #[arg(long, required_unless_present_any = ["list", "cancel"])]
        subject: Option<String>,
        #[arg(long, default_value = "")]
        body: String,
        /// Read the body from a file, or from stdin with `-`.
        #[arg(long)]
        body_file: Option<String>,
        #[arg(long)]
        list: bool,
        #[arg(long, value_name = "TIMER_ID")]
        cancel: Option<String>,
    },
    /// Confirm messages up to and including this id have been handled.
    ///
    /// For a session address (`<repo>.<8 hex digits>`) on a broker that serves them, this covers both
    /// mailboxes: the session's own up to the id, and the repo's shared one up to the newest unread
    /// message there at or before the id (never further, since its cursor is shared). `--by` is
    /// the acking session, default ADDR, which the broker records on a drained copy it passes.
    Ack {
        addr: String,
        up_to_id: String,
        /// The acking session's own address, when it is not ADDR.
        #[arg(long)]
        by: Option<String>,
        /// Ack only ADDR's mailbox, even though its name has a session address's shape.
        #[arg(long)]
        no_repo: bool,
    },
    /// Who is on the bus (addresses that have actually joined).
    Peers {
        /// Include provisional addresses: rows nothing has registered, mostly left by older brokers.
        #[arg(long)]
        all: bool,
        /// Instead: the addresses on one machine with unread mail that needs a session, for a
        /// launcher that starts ended sessions. Read-only. Needs broker 0.4.35 or later.
        #[arg(long, conflicts_with = "all")]
        pending: bool,
        /// With --pending: the machine to list. Default: the machine this client's token is for.
        #[arg(long, requires = "pending")]
        machine: Option<String>,
        /// With --pending: the kinds that count, comma-separated.
        #[arg(long, requires = "pending", default_value = "request,blocking,timer,job")]
        kinds: String,
        /// With --pending: one JSON object, {schema, machine, kinds, addresses}, for a program.
        #[arg(long, requires = "pending")]
        json: bool,
    },
    /// Migrate a mailbox: <to> starts answering to <from> and inherits its unread mail.
    ///
    /// Use when a session ended and its successor has a different derived address, so mail queued
    /// for the dead one would otherwise be stranded. Existing messages are not rewritten — the
    /// alias is resolved at delivery time, so history stays true.
    ///
    /// "Unread" afterwards is measured against the merged mailbox's ONE cursor, which becomes the
    /// older of the two, so a migration can never skip mail. The price is duplicates: mail <from>
    /// had already acked past that point is pending again under <to>. Nothing is lost. Check it
    /// and ack it again.
    Migrate { from: String, to: String },
    /// Pin this session's address so it stops being derived from the session id.
    ///
    /// Two problems, one fix: a derived address changes every restart, so a mailbox cannot carry
    /// over, and every session-directory pair leaves a permanent registry entry.
    Pin { addr: String },
    /// Drop this session's pin and go back to the derived address.
    Unpin,
    /// Retire an address (drops its registration and cursor, not its message history).
    Forget { addr: String },
    /// List mail addressed to something no registration answers to.
    ///
    /// Storage with no owner: no registration means nothing enumerates it and neither `forget` nor
    /// `prune` can reach it. Usually a mistyped recipient. `--delete <id>` clears one.
    Orphans {
        #[arg(long, default_value_t = 50)]
        limit: usize,
        #[arg(long)]
        delete: Option<String>,
    },
    /// Print the stored log for an address: sent and received, acked or not. Does NOT consume them
    /// or move the cursor.
    ///
    /// It is a log, not an unread view. After an `ack` it still prints the acked mail, so
    /// re-reading cannot show whether an ack worked. `--unread` lists exactly what is waiting
    /// (broker 0.4.23 or later). On an older broker, `peers` shows the unread count, and `--since
    /// <the id you last acked>` lists what came after it (your own later sends appear too).
    ///
    /// It also recovers a message that arrived truncated in a notification. Delivery is
    /// push-only, so without this the full text of a long message was unrecoverable once acked.
    Read {
        addr: String,
        /// Only messages after this message id — YYYYMMDDThhmmssmmm-nnnnnnnnn. NOT a timestamp.
        ///
        /// Ids are compared as text, so a timestamp does not narrow the read: it matches every
        /// stored row and returns the whole history looking like a filtered one. Anything that is
        /// not an id is refused rather than accepted.
        #[arg(long)]
        since: Option<String>,
        /// Only what is waiting: the mail the cursor says is unread, OLDEST first, so acking up to
        /// the last id shown skips nothing. Needs broker 0.4.23 or later; an older one is refused
        /// rather than having its full log printed as unread.
        #[arg(long, conflicts_with = "since")]
        unread: bool,
        /// With --unread: one JSON object, {addr, total, messages}, for a program to read. `total`
        /// counts everything waiting, shown or not, so `--limit 0` asks for the count alone.
        #[arg(long, requires = "unread")]
        json: bool,
        /// Every copy the broker made when it drained this address's mail into its repo mailbox,
        /// acked or not, with who handled each. Needs a broker that has the drain.
        #[arg(long, conflicts_with_all = ["since", "unread"])]
        drained: bool,
        #[arg(long, default_value_t = 20)]
        limit: usize,
        /// Read only ADDR's mailbox, even though its name has a session address's shape. Without it,
        /// a session address on a broker that serves them (0.5.0 or later) is read together with its
        /// repo mailbox: oldest first, each message naming the mailbox it is in.
        #[arg(long)]
        no_repo: bool,
    },
    /// Forget registrations with no live socket that have not been seen for a while.
    ///
    /// Dry run unless --yes. The registry gains an entry per session-directory and never loses one,
    /// so dead addresses accumulate — and a wildcard send fans out to every one of them.
    Prune {
        #[arg(long, default_value_t = 7)]
        days: i64,
        /// Provisional addresses (registered, never subscribed) expire on this much shorter clock.
        #[arg(long, default_value_t = 6)]
        provisional_hours: i64,
        #[arg(long)]
        yes: bool,
    },
    /// Messages saved on this machine because the broker could not be reached, and any it refused
    /// once it could. They go when the bus is back: the relay tries every 30 s, and so does the next
    /// `send`.
    Outbox {
        #[command(subcommand)]
        cmd: Option<OutboxCmd>,
    },
    /// Print the ws:// URL to hand to Monitor. Plain-http brokers only; for https, use `watch`.
    SubUrl { addr: String },
    /// Hold the broker connection on this machine and re-serve it on loopback.
    ///
    /// Monitor refuses to open a WebSocket to a private IP, so it cannot reach the broker directly;
    /// it can reach 127.0.0.1. One of these per MACHINE, multiplexing every session on it — run it
    /// as a service, not per session.
    Relay {
        #[arg(long, default_value = "127.0.0.1:9451")]
        listen: String,
    },
    /// Claude Code SessionStart hook. Reads the hook payload on stdin, emits hook JSON on stdout.
    SessionStart,
    /// Print this session's derived address and its Monitor subscribe URL.
    Whoami {
        /// One JSON object for a program to read: address, pinned, fallback, bound, inbox (the
        /// address whose mail is this session's), registered (null when the broker cannot say),
        /// broker and relay; and repo_address (the shared mailbox), session_address (what this
        /// session reads and signs as: the same as address) and member_of (the repo mailbox to pass
        /// to `watch --member-of`, null when this session reads only its own address).
        #[arg(long)]
        json: bool,
    },
    /// Replace the installed binary with a newer one, WITHOUT stopping anything.
    ///
    /// A running executable cannot be overwritten but can be renamed, so the installed binary is
    /// moved aside (keeping its version in the name) and the new one copied into place. Processes
    /// already running keep executing the old file, undisturbed and still on the old build; only new
    /// invocations pick up the new one.
    ///
    /// Nothing is killed and nothing is restarted — which is what makes this safe on a machine whose
    /// relay supervisor is broken, where killing the relay would leave every session on it deaf with
    /// no way back. The price is that long-lived processes stay on the old build until something
    /// restarts them, and this command reports exactly which ones rather than deciding for you.
    Update {
        /// New binary to install. Defaults to this repo's `target/release` build.
        #[arg(long)]
        from: Option<String>,
        /// Installed binary to replace. Defaults to this platform's install location.
        #[arg(long)]
        to: Option<String>,
        /// Say what would change, then stop.
        #[arg(long)]
        dry_run: bool,
        /// Install even when the source is OLDER than what is already installed.
        ///
        /// Needed for a deliberate rollback. Without it an older source is refused, because the
        /// default source is this repo's last `target/release` build and that can be months behind
        /// the installed binary — a downgrade nobody asked for, machine-wide and silent.
        #[arg(long)]
        force: bool,
    },
    /// Install a newer build if one is available, and do nothing otherwise. Never fails.
    ///
    /// Built for a machine's startup script to call, unattended, once per boot: it decides for
    /// itself whether there is anything to do and **always exits 0**, because a starter that cannot
    /// bring the fleet up because an update check failed is worse than a machine on yesterday's
    /// build. Nothing is killed or restarted, exactly as `update`.
    ///
    /// The source is the first of: `--from`, `AMB_UPDATE_SOURCE`, `update_source` in the config
    /// file, and otherwise the latest GitHub release of `update_repo` (default
    /// `AlonRR/agent-msg-bus`): the asset for this platform and its `.sha256` are downloaded, the
    /// hash is checked, the binary must report the release tag as its version, and it is installed
    /// only if newer. That last source is ON by default; `AMB_AUTO_UPDATE=0` or
    /// `"auto_update": false` in the config file turns it off, and then a machine with no explicit
    /// source never self-updates. This repo's `target/release` build is never an implicit source.
    SelfUpdate {
        /// Binary to install from, overriding every other source.
        #[arg(long)]
        from: Option<String>,
        /// Installed binary to replace. Defaults to this platform's install location.
        #[arg(long)]
        to: Option<String>,
        /// Say what would happen, change nothing.
        #[arg(long)]
        dry_run: bool,
        /// What the SessionStart hook runs in the background: at most one attempt per 6 hours per
        /// machine (a stamp in the install folder), and a lock so two sessions starting together
        /// do not both update.
        #[arg(long)]
        auto: bool,
    },
    /// Subscribe and print each message as a line, reconnecting forever.
    ///
    /// Use this with Monitor's `command:` form instead of `ws:`. Monitor's ws source ENDS the watch
    /// when the socket closes and does not retry, so a relay restart leaves the session deaf until a
    /// human re-arms it. This reconnects internally, so a relay restart does not end the watch.
    /// Monitor itself may still expire it; the session must re-arm when Monitor says so.
    Watch {
        #[arg(required_unless_present = "pending")]
        addr: Option<String>,
        #[arg(long)]
        relay: Option<String>,
        /// Instead of a mailbox: the broker's feed of one machine's waking mail, one JSON line per
        /// message and address, `{address, id, kind, ts}`, for a launcher that starts ended
        /// sessions. Claims no address and reads no mail. Nothing is replayed: run
        /// `peers --pending --json` on each `connected` line. Needs broker 0.4.35 or later.
        #[arg(long, conflicts_with_all = ["addr", "relay", "fallback"])]
        pending: bool,
        /// With --pending: the machine to watch. Default: the machine this client's token is for.
        #[arg(long, requires = "pending")]
        machine: Option<String>,
        /// With --pending: the kinds that count, comma-separated.
        #[arg(long, requires = "pending", default_value = "request,blocking,timer,job")]
        kinds: String,
        /// Name to bind instead if ADDR is already held by another live session on this machine.
        ///
        /// This is what makes a repo-scoped address safe to claim optimistically: the collision is
        /// discovered as a 409 at claim time rather than guessed in advance, so the common case
        /// (one session per repo) gets the stable name and the rare case still gets a mailbox.
        /// Omit it for a PINNED address — a pin is an explicit identity, and a collision on one
        /// should fail loudly rather than quietly answer to a different name.
        #[arg(long)]
        fallback: Option<String>,
        /// A repo mailbox to read as well, over this same connection: mail sent to it is pushed
        /// here, each frame names the `mailbox` it came from, and another session's ack of it
        /// arrives as a `{"frame":"cursor","mailbox":…,"up_to":…}` frame. Needs a broker with
        /// membership; an older one ignores it and only ADDR's mail arrives.
        #[arg(long, conflicts_with = "pending")]
        member_of: Option<String>,
        /// Do not read the repo mailbox, even though ADDR has a session address's shape. Without
        /// this, such an ADDR is watched as a member of its repo mailbox.
        #[arg(long, conflicts_with_all = ["pending", "member_of"])]
        no_repo: bool,
    },
    /// Run a command and report on it to a session as bus mail: when it ends, and when it prints
    /// a line you asked about.
    Job {
        #[command(subcommand)]
        cmd: JobCmd,
    },
}

#[derive(Subcommand)]
enum JobCmd {
    /// Run COMMAND and send TO a message of kind `job` when it ends: how it ended, the run time and
    /// the last lines of output. Exits with the command's own code.
    ///
    /// For a job that runs longer than the session, start this under the machine's own supervisor
    /// (a systemd unit or `systemd-run`, a scheduled task), not a session's background shell,
    /// which is reaped. The output still reaches this process's stdout and stderr, so the
    /// supervisor's log keeps it. The lines a message carries are stored on the broker.
    Run {
        /// The session to tell: its bus address.
        #[arg(long)]
        to: String,
        /// Send from this address instead of `<machine>/job`. Must be on this token's machine.
        /// It may be TO only with a broker that delivers a sender its own mail.
        #[arg(long)]
        from: Option<String>,
        /// What the messages call the job. Default: the command, cut short.
        #[arg(long)]
        name: Option<String>,
        /// Also report lines that match this regular expression. Needs --every.
        #[arg(long = "match", value_name = "REGEX", requires = "every")]
        pattern: Option<String>,
        /// With --match: report matches at most once per this interval (30s, 10m, 2h, 1d). The
        /// first match goes at once; later ones wait and go together. The end is never held back.
        #[arg(long, requires = "pattern")]
        every: Option<String>,
        /// How many of the last output lines the end message carries; 0 for none.
        #[arg(long, default_value_t = 20)]
        tail: usize,
        /// The command and its arguments, after `--`.
        #[arg(last = true, required = true, num_args = 1..)]
        command: Vec<String>,
    },
    /// Watch something already running: a process (--pid), sending TO a message when it ends, and
    /// or a file (--file) such as its log, sending lines added to it that match --match.
    ///
    /// Only lines added after the watch starts count. Watching a file alone runs until stopped and
    /// sends matches only. On Windows the end message carries the process's exit code; on Linux it
    /// can't, since only a process's parent learns it: use `job run` when the code matters.
    #[command(group(clap::ArgGroup::new("target").args(["pid", "file"]).required(true).multiple(true)))]
    Watch {
        /// The session to tell: its bus address.
        #[arg(long)]
        to: String,
        /// Send from this address instead of `<machine>/job`. Must be on this token's machine.
        /// It may be TO only with a broker that delivers a sender its own mail.
        #[arg(long)]
        from: Option<String>,
        /// What the messages call the job. Default: `pid <pid>`, or the file's name.
        #[arg(long)]
        name: Option<String>,
        /// The process to watch. Report when it ends.
        #[arg(long)]
        pid: Option<u32>,
        /// A file to follow from its end, like `tail -F`; a truncated or replaced file is read
        /// again from its start.
        #[arg(long)]
        file: Option<std::path::PathBuf>,
        /// Report lines added to --file that match this regular expression. Needs --every.
        #[arg(long = "match", value_name = "REGEX", requires_all = ["every", "file"])]
        pattern: Option<String>,
        /// With --match: report matches at most once per this interval (30s, 10m, 2h, 1d).
        #[arg(long, requires = "pattern")]
        every: Option<String>,
        /// How many of the last lines added to --file the end message carries; 0 for none.
        #[arg(long, default_value_t = 20)]
        tail: usize,
    },
}

/// What a `job` command reports on.
enum JobTarget<'a> {
    Run(&'a [String]),
    Watch { pid: Option<u32>, file: Option<&'a std::path::Path> },
}

/// `job run` and `job watch`: checks everything that can be wrong before anything starts, since a
/// mistake found when a days-long job ends costs the report it existed for. Returns the exit code.
#[allow(clippy::too_many_arguments)]
fn job_run(
    cli: &Cli,
    to: &str,
    from: Option<&str>,
    name: Option<&str>,
    pattern: Option<&str>,
    every: Option<&str>,
    tail: usize,
    target: JobTarget,
) -> i32 {
    use agent_msg_bus::job;
    let verb = match target {
        JobTarget::Run(_) => "run",
        JobTarget::Watch { .. } => "watch",
    };
    let usage = |msg: String| {
        eprintln!("agent-msg-bus: job {verb}: {msg}");
        2
    };
    let from = match from {
        Some(f) => f.to_string(),
        None => match agent_msg_bus::hook::load_config() {
            Some(c) if !c.machine.is_empty() => job::default_from(&c.machine),
            _ => {
                return usage(
                    "no machine in this client's config to send from; pass --from <machine>/job".into(),
                )
            }
        },
    };
    let pattern = match pattern {
        Some(p) => match regex_lite::Regex::new(p) {
            Ok(re) => Some((re, p.to_string())),
            Err(e) => return usage(format!("--match `{p}` is not a regular expression: {e}")),
        },
        None => None,
    };
    let every = match every {
        Some(e) => match job::parse_interval(e) {
            Ok(d) => Some((d, e.to_string())),
            Err(msg) => return usage(format!("--every {msg}")),
        },
        None => None,
    };
    let (url, token, ca_file) = resolve_conn(cli);
    let c = cli_client(&url, &token, &ca_file);
    // A broker from before self-delivery stores such a report and never delivers it, so ask before
    // the command runs.
    if from == to {
        let why = match c.broker_health() {
            Some(h) if h.get("self_delivery").and_then(|v| v.as_bool()) == Some(true) => None,
            Some(_) => Some("this broker does not deliver a sender its own mail"),
            None => Some("the broker could not be asked whether it delivers a sender its own mail"),
        };
        if let Some(why) = why {
            return usage(format!(
                "--to {to} is the address the job sends from, and {why}; pass --from with another address on this machine"
            ));
        }
    }
    let default_name = match &target {
        JobTarget::Run(command) => job::default_name(command),
        JobTarget::Watch { pid: Some(p), .. } => format!("pid {p}"),
        JobTarget::Watch { file: Some(f), .. } => {
            f.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_else(|| f.display().to_string())
        }
        JobTarget::Watch { .. } => unreachable!("clap requires --pid or --file"),
    };
    let opts = job::RunOpts {
        from: from.clone(),
        name: name.map(str::to_string).unwrap_or(default_name),
        pattern,
        every,
        tail,
        command: match &target {
            JobTarget::Run(command) => command.to_vec(),
            JobTarget::Watch { .. } => Vec::new(),
        },
        // `AMB_JOB_RETRY_MS` shortens the retries for tests.
        retry_for: std::env::var("AMB_JOB_RETRY_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .map_or(job::RETRY_FOR, std::time::Duration::from_millis),
    };
    // No sender advisory: `<machine>/job` is never registered, by design, so it would warn on
    // every message, and nothing reads replies to it.
    // Each message keeps one repeat key over its retries and into the outbox, so one the broker
    // stored before the answer was lost is not stored again.
    let outbox = Outbox::new(&url);
    let c = send_client(&url, &token, &ca_file);
    // The message last tried, and whether its failure was one to hold it for.
    let last: std::cell::RefCell<Option<(Draft, bool)>> = Default::default();
    let send = |subject: &str, body: &str| {
        let d = match last.borrow().as_ref() {
            Some((d, _)) if d.subject == subject && d.body == body => d.clone(),
            _ => Draft {
                from: from.clone(),
                to: to.to_string(),
                kind: "job".to_string(),
                subject: subject.to_string(),
                body: body.to_string(),
                reply_to: String::new(),
                receipt: false,
                key: outbox::new_key(),
                own_key: false,
            },
        };
        let (result, holdable) = match outbox.attempt(&c, &d) {
            Attempt::Sent(v) => (
                agent_msg_bus::client::sent_id(to, false, false, &v).map_err(|e| e.to_string()),
                false,
            ),
            Attempt::Hold(why) => (Err(why), true),
            Attempt::Fail(e) => (Err(e.to_string()), false),
        };
        *last.borrow_mut() = Some((d, holdable));
        result
    };
    let hold = |subject: &str, body: &str| match last.borrow().as_ref() {
        Some((d, true)) if d.subject == subject && d.body == body => match outbox.hold(d) {
            Ok(id) => Some(id),
            Err(e) => {
                eprintln!("agent-msg-bus: job: could not save the message either: {e}");
                None
            }
        },
        _ => None,
    };
    match target {
        JobTarget::Run(_) => job::run(&opts, &send, &hold),
        JobTarget::Watch { pid, file } => job::watch(&opts, pid, file, &send, &hold),
    }
}

/// Resolve broker URL, token and CA file: explicit flag/env first, then
/// `~/.agent-msg-bus/config.json`.
///
/// The config fallback is what lets the relay run as a Scheduled Task or systemd unit without a
/// token on its command line or in a unit file - the two places a secret is most likely to be read
/// by something that should not have it.
fn resolve_conn(cli: &Cli) -> (String, String, String) {
    let default_url = "http://127.0.0.1:9450";
    let cfg = agent_msg_bus::hook::load_config();
    let url = if cli.url != default_url {
        cli.url.clone()
    } else {
        cfg.as_ref().map(|c| c.url.clone()).unwrap_or_else(|| cli.url.clone())
    };
    let token = if !cli.token.is_empty() {
        cli.token.clone()
    } else {
        cfg.as_ref().map(|c| c.token.clone()).unwrap_or_default()
    };
    let ca_file = if !cli.ca_file.is_empty() {
        cli.ca_file.clone()
    } else {
        cfg.as_ref().map(|c| c.ca_file.clone()).unwrap_or_default()
    };
    (url, token, ca_file)
}

/// `group add|remove|list|requests|approve|refuse`: the database file is opened, no broker is
/// contacted. A broker running on the file sees the change on its next request.
fn group_host(cmd: &GroupCmd) -> ! {
    // `Store::open` makes a missing file, which is right for `serve` and wrong here: the change would
    // go into a new, empty database no broker reads, and be reported as made.
    let open = |db: &str| {
        if !std::path::Path::new(db).is_file() {
            fail(&format!("there is no database {db}: give the running broker's own file with --db"));
        }
        match agent_msg_bus::store::Store::open(db) {
            Ok(s) => s,
            Err(e) => fail(&format!("cannot open database {db}: {e}")),
        }
    };
    let sql = |e: rusqlite::Error| -> ! { fail(&e.to_string()) };
    match cmd {
        GroupCmd::Add { list, entry, db } => match open(db).list_add(list, entry).unwrap_or_else(|e| sql(e)) {
            Ok(true) => println!("added {entry} to {list}"),
            Ok(false) => println!("{entry} is on {list} already"),
            Err(why) => fail(&why),
        },
        GroupCmd::Remove { list, entry, db } => match open(db).list_remove(list, entry).unwrap_or_else(|e| sql(e)) {
            Ok(true) => println!("removed {entry} from {list}"),
            Ok(false) => println!("{entry} is not on {list}"),
            Err(why) => fail(&why),
        },
        GroupCmd::List { list, db } => {
            let lists = open(db).all_lists(None).unwrap_or_else(|e| sql(e));
            let shown: Vec<_> = lists.iter().filter(|(l, _)| list.as_ref().is_none_or(|w| w == l)).collect();
            if shown.is_empty() {
                println!("no entries{}", list.as_ref().map(|l| format!(" on {l}")).unwrap_or_default());
            }
            for (l, entries) in shown {
                println!("{l}");
                for e in entries {
                    println!("  {e}");
                }
            }
        }
        GroupCmd::Requests { all, db } => {
            let reqs = open(db).requests((!all).then_some("waiting")).unwrap_or_else(|e| sql(e));
            if reqs.is_empty() {
                println!("no requests{}", if *all { "" } else { " waiting" });
            }
            for r in reqs {
                println!("{}  {}  {}", r.id, r.state, r.expectation());
                println!("    asked by {} (machine {}) at {}", r.asker, r.machine, r.created_at);
                println!("    their words: {}", if r.reason.is_empty() { "(none)" } else { &r.reason });
                if r.state == "waiting" {
                    println!("    approve: agent-msg-bus group approve {} --expect \"{}\"", r.id, r.expectation());
                }
            }
        }
        GroupCmd::Approve { id, expect, db } => match open(db).approve_request(*id, expect).unwrap_or_else(|e| sql(e)) {
            Ok(r) => println!("approved request {id}: {}", r.expectation()),
            Err(why) => fail(&why),
        },
        GroupCmd::Refuse { id, db } => match open(db).refuse_request(*id).unwrap_or_else(|e| sql(e)) {
            Ok(r) => println!("refused request {id}: {}", r.expectation()),
            Err(why) => fail(&why),
        },
        GroupCmd::Request { .. } => unreachable!("goes through the broker"),
    }
    std::process::exit(0)
}

fn fail(why: &str) -> ! {
    eprintln!("agent-msg-bus: {why}");
    std::process::exit(1)
}

/// `group request`: the address that asks and, for join and leave, its repo mailbox, from this
/// session unless given.
fn group_request(
    c: &Client,
    action: RequestAction,
    list: &str,
    entry: Option<&str>,
    reason: &str,
    from: Option<&str>,
) -> Result<(), Box<dyn std::error::Error>> {
    let own = || -> Option<agent_msg_bus::hook::Identity> {
        let cfg = agent_msg_bus::hook::load_config()?;
        let cwd = std::env::current_dir().ok()?.to_string_lossy().to_string();
        let session = std::env::var("CLAUDE_CODE_SESSION_ID").unwrap_or_default();
        Some(agent_msg_bus::hook::derive_identity(&cfg.machine, &cwd, &session, true))
    };
    let from_addr = match from {
        Some(f) => f.to_string(),
        None => own().map(|i| i.address).ok_or("cannot tell this session's address: pass --from")?,
    };
    let (wire, entry) = match action {
        RequestAction::Join | RequestAction::Leave => {
            let entry = match entry {
                Some(e) => e.to_string(),
                None => own().map(|i| i.repo_address).ok_or("cannot tell this session's repo mailbox: name it after the group")?,
            };
            (if matches!(action, RequestAction::Join) { "add" } else { "remove" }, entry)
        }
        RequestAction::Add | RequestAction::Remove => {
            let entry = entry.ok_or("name the recipient after the list")?.to_string();
            (if matches!(action, RequestAction::Add) { "add" } else { "remove" }, entry)
        }
    };
    let v = c.list_request(&from_addr, list, wire, &entry, reason)?;
    let id = v["request"].as_i64().unwrap_or_default();
    if v["duplicate"].as_bool() == Some(true) {
        println!("request {id} is waiting already: {list} {wire} {entry}");
    } else {
        println!("request {id} stored, waiting for the owner: {list} {wire} {entry}");
    }
    Ok(())
}

/// `key new` and `key public`: no broker is contacted.
fn key_command(cmd: &KeyCmd) {
    let result: Result<(), String> = match cmd {
        KeyCmd::New { out } => (|| {
            let key = agent_msg_bus::sign::new_key()?;
            let mut opts = std::fs::OpenOptions::new();
            // `create_new`: never overwrite a key, which would lock a signer out of its address.
            opts.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                opts.mode(0o600);
            }
            let mut f = opts.open(out).map_err(|e| format!("cannot create {out}: {e}"))?;
            std::io::Write::write_all(
                &mut f,
                format!("{}\n", agent_msg_bus::sign::to_hex(&key.to_bytes())).as_bytes(),
            )
            .map_err(|e| format!("cannot write {out}: {e}"))?;
            // The public key alone goes to stdout, so it can be captured and put in the broker's keys file.
            println!("{}", agent_msg_bus::sign::public_hex(&key));
            eprintln!(
                "agent-msg-bus: private key written to {out}. Only the account that signs may be able \
                 to read it; it is not protected by anything else. Put the public key above in the \
                 broker's keys file under the address, by hand."
            );
            Ok(())
        })(),
        KeyCmd::Public { key } => agent_msg_bus::sign::load_key(key)
            .map(|k| println!("{}", agent_msg_bus::sign::public_hex(&k))),
    };
    if let Err(e) = result {
        eprintln!("agent-msg-bus: {e}");
        std::process::exit(1);
    }
}

/// The client for a CLI command. An unusable `ca_file` ends the command here, naming the file,
/// rather than surfacing later as a certificate error that names nothing.
fn cli_client(url: &str, token: &str, ca_file: &str) -> Client {
    Client::configured(url, token, agent_msg_bus::client::DEFAULT_TIMEOUT, ca_file).unwrap_or_else(
        |e| {
            eprintln!("agent-msg-bus: {e}");
            std::process::exit(1);
        },
    )
}

/// The command line has grown past what the main thread's 1 MB stack on Windows holds in a debug
/// build (parsing alone overflowed it), so everything runs on a thread with room.
fn main() {
    let run = std::thread::Builder::new().stack_size(32 * 1024 * 1024).spawn(real_main);
    match run.map(|h| h.join()) {
        Ok(Ok(())) => {}
        Ok(Err(_)) => std::process::exit(101),
        Err(e) => {
            eprintln!("agent-msg-bus: cannot start: {e}");
            std::process::exit(1);
        }
    }
}

fn real_main() {
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Serve {
            listen,
            db,
            tokens,
            insecure_no_auth,
            token_binding,
            read_binding,
            read_enforce,
            keys,
            sweep_minutes,
            provisional_hours,
            drain_after,
            limit_sends,
            requests_to,
        } => {
            let drain_grace = drain_after.as_deref().map(|d| {
                agent_msg_bus::server::parse_duration(d).unwrap_or_else(|why| {
                    eprintln!("agent-msg-bus: --drain-after: {why}");
                    std::process::exit(2);
                })
            });
            serve(
                &listen,
                &db,
                tokens.as_deref(),
                insecure_no_auth,
                token_binding,
                read_binding,
                &read_enforce,
                keys.as_deref(),
                sweep_minutes,
                provisional_hours,
                drain_grace,
                &limit_sends,
                requests_to.as_deref(),
            )
        }
        Cmd::Group { cmd: ref gcmd } if !matches!(gcmd, GroupCmd::Request { .. }) => group_host(gcmd),
        Cmd::Relay { ref listen } => {
            let listen = listen.clone();
            let (url, token, ca_file) = resolve_conn(&cli);
            relay(&listen, &url, &token, &ca_file)
        }
        Cmd::Outbox { ref cmd } => outbox_command(cmd.as_ref()),
        Cmd::SessionStart => agent_msg_bus::hook::run(),
        Cmd::Watch { pending: true, ref machine, ref kinds, .. } => {
            let (url, token, ca_file) = resolve_conn(&cli);
            watch_pending(&url, &token, &ca_file, machine.as_deref(), kinds)
        }
        Cmd::Watch { ref addr, ref relay, ref fallback, ref member_of, no_repo, .. } => {
            let relay = relay.clone().or_else(|| {
                agent_msg_bus::hook::load_config().map(|c| c.relay)
            }).unwrap_or_else(|| "127.0.0.1:9451".to_string());
            let addr = addr.as_deref().unwrap_or_default();
            // A session address is watched as a member of its repo mailbox unless told not to. The
            // relay checks the broker serves it, and says so on the stream when it does not.
            //
            // Only when the broker does not say it is too old. A name of this shape below the gate is
            // the old fallback name (`<repo>.<8 hex>`), which connected with no membership and must
            // keep doing so: the relay refuses `member_of` there. A broker that cannot be asked right
            // now is not "too old": the watch retries for ever, and the relay checks at every connect.
            let member_of = member_of.clone().or_else(|| {
                if no_repo {
                    return None;
                }
                let repo = agent_msg_bus::hook::repo_of_session_address(addr)?;
                let (url, token, ca_file) = resolve_conn(&cli);
                let client = Client::configured(&url, &token, std::time::Duration::from_secs(5), &ca_file).ok()?;
                (!matches!(full_gate(&client, &relay), agent_msg_bus::hook::Gate::Closed(_))).then_some(repo)
            });
            watch(&relay, addr, fallback.clone(), member_of)
        }
        Cmd::Whoami { json } => whoami(&cli, json),
        Cmd::Job { cmd: JobCmd::Run { ref to, ref from, ref name, ref pattern, ref every, tail, ref command } } => {
            let target = JobTarget::Run(command);
            std::process::exit(job_run(&cli, to, from.as_deref(), name.as_deref(), pattern.as_deref(), every.as_deref(), tail, target))
        }
        Cmd::Job { cmd: JobCmd::Watch { ref to, ref from, ref name, pid, ref file, ref pattern, ref every, tail } } => {
            let target = JobTarget::Watch { pid, file: file.as_deref() };
            std::process::exit(job_run(&cli, to, from.as_deref(), name.as_deref(), pattern.as_deref(), every.as_deref(), tail, target))
        }
        Cmd::Key { ref cmd } => key_command(cmd),
        Cmd::Update { ref from, ref to, dry_run, force } => {
            update(from.as_deref(), to.as_deref(), dry_run, force)
        }
        Cmd::SelfUpdate { ref from, ref to, dry_run, auto } => {
            self_update(from.as_deref(), to.as_deref(), dry_run, auto)
        }
        _ => run_client(&cli),
    }
}

#[tokio::main]
async fn watch(relay: &str, addr: &str, fallback: Option<String>, member_of: Option<String>) -> ! {
    agent_msg_bus::watch::run_member(relay, addr, fallback.as_deref(), member_of.as_deref()).await
}

#[tokio::main]
async fn watch_pending(url: &str, token: &str, ca_file: &str, machine: Option<&str>, kinds: &str) -> ! {
    agent_msg_bus::watch::run_pending(url, token, ca_file, machine, kinds).await
}

/// Say what `tidy` did to the replaced builds. Silent when there was nothing to do.
fn print_tidy(t: &agent_msg_bus::update::Tidy, dry_run: bool) {
    let verb = if dry_run { "would " } else { "" };
    if !t.moved.is_empty() {
        println!("old builds: {verb}move {} into the old/ folder beside the binary", t.moved.len());
    }
    if !t.removed.is_empty() {
        let kept: Vec<String> = t
            .kept
            .iter()
            .filter_map(|p| p.file_name().map(|f| f.to_string_lossy().into_owned()))
            .collect();
        println!(
            "old builds: {verb}remove {}, keeping the newest {}: {}",
            t.removed.len(),
            t.kept.len(),
            kept.join(", ")
        );
    }
    // Usually a build some process is still running, which Windows will not delete. It is left
    // alone, and the next tidy tries again.
    for (p, why) in &t.failed {
        println!("old builds: left {} ({why})", p.display());
    }
}

/// Swap the installed binary. Reports what stays on the old build; never restarts anything.
fn update(from: Option<&str>, to: Option<&str>, dry_run: bool, force: bool) {
    use agent_msg_bus::update as up;
    let from = from.map(std::path::PathBuf::from).unwrap_or_else(up::default_source_path);
    let to = to.map(std::path::PathBuf::from).unwrap_or_else(up::default_install_path);

    let plan = match up::plan(&from, &to) {
        Ok(p) => p,
        Err(e) => {
            eprintln!("agent-msg-bus: {e}");
            std::process::exit(1);
        }
    };

    println!("from : {}  ({})", plan.from.display(), plan.from_version);
    println!(
        "to   : {}  ({})",
        plan.to.display(),
        plan.to_version.clone().unwrap_or_else(|| "not installed, or too old to report".into())
    );

    if plan.already_current() {
        println!("\nalready on {}; nothing to install.", plan.from_version);
        // Still tidy: this is how a machine cleans up the builds earlier releases left lying
        // around, without having to wait for a newer one.
        print_tidy(&up::tidy(&to, up::KEEP_OLD, dry_run), dry_run);
        return;
    }
    // Before --dry-run, deliberately: a dry run of a refused update should report the refusal, not
    // describe a swap that would not happen.
    if let Some(why) = plan.downgrade_refusal() {
        if !force {
            eprintln!("\nagent-msg-bus: {why}");
            std::process::exit(1);
        }
        println!(
            "\n--force: installing {} over the newer {} deliberately.",
            plan.from_version,
            plan.to_version.clone().unwrap_or_default()
        );
    }
    if dry_run {
        println!("\n--dry-run: would move the installed binary to {}", plan.backup.display());
        print_tidy(&up::tidy_with(&to, up::KEEP_OLD, true, Some(&plan.backup)), true);
        return;
    }

    if let Err(e) = up::apply(&plan) {
        eprintln!("agent-msg-bus: {e}");
        std::process::exit(1);
    }
    println!("\ninstalled {} at {}", plan.from_version, plan.to.display());
    println!("previous build kept at {}", plan.backup.display());
    print_tidy(&up::tidy(&to, up::KEEP_OLD, false), false);

    // The whole point of the rename-swap is that these are STILL RUNNING. Saying so is not a
    // warning about a failure; it is the completion report. An update that silently left a relay on
    // the old build would be the same class of quiet half-done state this project keeps fixing.
    let holders = up::processes_still_on_the_old_build();
    println!();
    if holders.is_empty() {
        println!("Nothing is running the old binary. The next invocation of anything uses the new one.");
    } else {
        println!("STILL RUNNING THE OLD BUILD — nothing was killed, by design:");
        for h in &holders {
            println!("  {h}");
        }
        println!();
        println!("Each keeps the build it started with until it is restarted:");
        println!("  - a session picks the new build up at its next start, when the SessionStart");
        println!("    hook runs the installed binary (a `watch`, if one was deliberately started,");
        println!("    keeps the old build until that watch is restarted);");
        println!("  - the relay updates only when the relay is restarted, which is a decision about");
        println!("    whether this machine can get its relay back — check that its supervisor can");
        println!("    actually relaunch it BEFORE stopping it.");
    }
}

/// The version the broker named in config reports on `/health`, or `None` when there is no config,
/// it cannot be reached within 5 seconds, or it names no version.
fn broker_version() -> Option<String> {
    let c = agent_msg_bus::hook::load_config()?;
    let client = Client::configured(&c.url, &c.token, std::time::Duration::from_secs(5), &c.ca_file).ok()?;
    client.broker_health()?.get("version")?.as_str().map(str::to_string)
}

/// `self-update` — install a newer build if there is one, and never be the reason a boot fails.
///
/// The starter script calls this once per boot and passes no arguments, which is the whole point:
/// every decision lives here, so the starter is one fixed line that never needs revisiting. It
/// **always exits 0**, including when the swap itself fails — a machine left on yesterday's build is
/// a much smaller problem than a fleet that did not start because an update check went wrong. A
/// failure is still said out loud, on stderr, rather than swallowed.
fn self_update(from: Option<&str>, to: Option<&str>, dry_run: bool, auto: bool) {
    use agent_msg_bus::autoupdate as au;

    let to = to.map(std::path::PathBuf::from).unwrap_or_else(au::installed_path);
    let cfg_source = agent_msg_bus::hook::load_config().map(|c| c.update_source).unwrap_or_default();
    let env_source = std::env::var("AMB_UPDATE_SOURCE").unwrap_or_default();

    // `--auto` is what the session-start hook runs. Gated here, under a lock, because the hook only
    // peeked at the stamp: two sessions starting together both saw "due". The stamp is written
    // BEFORE the attempt, so a failed one (offline, rate limited) still counts.
    let _lock;
    let mut log_dir = None;
    if auto && !dry_run {
        let dir = to.parent().map(std::path::Path::to_path_buf).unwrap_or_default();
        if !au::due(&dir) {
            println!("self-update: the last attempt was under 6 hours ago; nothing to do.");
            return;
        }
        let Some(lock) = au::try_lock(&dir) else {
            println!("self-update: another update is running; nothing to do.");
            return;
        };
        if !au::due(&dir) {
            println!("self-update: another session just tried; nothing to do.");
            return;
        }
        if let Err(e) = au::mark(&dir) {
            println!("self-update: cannot write the stamp in {} ({e}); nothing to do.", dir.display());
            return;
        }
        _lock = lock;
        log_dir = Some(dir);
    }

    self_update_attempt(from, &to, dry_run, &env_source, &cfg_source);

    // The detached run has nobody to read its stdout, so every attempt leaves one line in
    // `self-update.log` beside the binary, and `whoami` shows a recent held-back or failed one.
    if let Some(dir) = log_dir {
        if let Some((source, outcome)) = OUTCOME.lock().ok().and_then(|mut o| o.take()) {
            au::append_log(&dir, &source, &outcome);
        }
    }
}

/// What the attempt ended as: (source, outcome), for `self-update.log`.
static OUTCOME: std::sync::Mutex<Option<(String, String)>> = std::sync::Mutex::new(None);

fn note(source: &str, outcome: String) {
    if let Ok(mut o) = OUTCOME.lock() {
        *o = Some((source.to_string(), outcome));
    }
}

fn self_update_attempt(from: Option<&str>, to: &std::path::Path, dry_run: bool, env_source: &str, cfg_source: &str) {
    use agent_msg_bus::autoupdate as au;
    use agent_msg_bus::update as up;
    let to = to.to_path_buf();

    let Some(from) = up::resolve_source(from, Some(env_source), Some(cfg_source))
    else {
        // No explicit source: the latest GitHub release, unless switched off.
        if !au::enabled() {
            note("none", "skipped: no source configured and automatic updates are off".into());
            println!(
                "self-update: no source configured and automatic updates are off (AMB_AUTO_UPDATE \
                 or `auto_update` in the config file); nothing to do."
            );
            return;
        }
        let source = format!("github {}", au::repo());
        let before = if to.exists() { up::version_of(&to) } else { None };
        match au::run(&au::api_base(), &au::repo(), &to, dry_run, &|new, inst| {
            up::minor_guard(new, inst, &broker_version)
        }) {
            au::Outcome::Nothing(why) => {
                note(&source, au::classify_nothing(&why));
                println!("self-update: {why}.")
            }
            au::Outcome::Failed(why) => {
                note(&source, format!("failed: {why}"));
                eprintln!("self-update: FAILED: {why} - continuing.")
            }
            au::Outcome::Installed { version, to, backup } => {
                note(&source, format!("installed {} -> {version}", before.as_deref().unwrap_or("none")));
                println!("self-update: installed {version} at {} from the GitHub release", to.display());
                println!("self-update: previous build kept at {}", backup.display());
                let holders = up::processes_still_on_the_old_build();
                if !holders.is_empty() {
                    println!(
                        "self-update: {} process(es) still run the old build - nothing was killed, \
                         by design; each picks the new one up when it next starts.",
                        holders.len()
                    );
                }
            }
        }
        return;
    };
    let source = from.display().to_string();
    if !from.exists() {
        note(&source, "skipped: the source does not exist".into());
        println!("self-update: source {} does not exist; nothing to do.", from.display());
        return;
    }

    let source_version = up::version_of(&from);
    let installed = if to.exists() { up::version_of(&to) } else { None };

    match up::decide(source_version.as_deref(), installed.as_deref()) {
        up::SelfUpdate::NoSource => {
            note(&source, "skipped: the source could not report a version".into());
            println!("self-update: {} could not report a version; nothing to do.", from.display())
        }
        up::SelfUpdate::AlreadyCurrent(v) => {
            note(&source, "up to date".into());
            println!("self-update: already on {v}; nothing to do.")
        }
        up::SelfUpdate::SourceIsOlder { source: src, installed } => {
            note(&source, format!("skipped: the source is {src}, older than the installed {installed}"));
            println!(
                "self-update: the source is {src} and {installed} is installed — keeping the newer \
                 one. Nothing to do."
            )
        }
        up::SelfUpdate::CannotCompare { source: src, installed } => {
            note(&source, format!("skipped: cannot compare {src} with the installed {installed}"));
            println!(
                "self-update: cannot tell whether {src} is newer than the installed {installed}, so \
                 nothing was changed."
            )
        }
        up::SelfUpdate::Install { version } => {
            if let Err(why) = up::minor_guard(&version, installed.as_deref(), &broker_version) {
                note(&source, au::classify_nothing(&why));
                println!("self-update: {why}");
                return;
            }
            if dry_run {
                println!(
                    "self-update: --dry-run: would install {version} from {} over {}",
                    from.display(),
                    to.display()
                );
                return;
            }
            match up::plan(&from, &to).and_then(|p| up::apply(&p).map(|()| p)) {
                Ok(p) => {
                    note(&source, format!("installed {} -> {version}", installed.as_deref().unwrap_or("none")));
                    println!("self-update: installed {version} at {}", p.to.display());
                    println!("self-update: previous build kept at {}", p.backup.display());
                    print_tidy(&up::tidy(&p.to, up::KEEP_OLD, false), false);
                    let holders = up::processes_still_on_the_old_build();
                    if !holders.is_empty() {
                        println!(
                            "self-update: {} process(es) still run the old build — nothing was \
                             killed, by design; each picks the new one up when it next starts.",
                            holders.len()
                        );
                    }
                }
                // Loud, and still exit 0: the caller is a boot task that has a fleet to start.
                Err(e) => {
                    note(&source, format!("failed: {e}"));
                    eprintln!("self-update: FAILED to install {version}: {e} — continuing.")
                }
            }
        }
    }
}

/// The line a sender reads back to check they addressed the message they think they did.
///
/// Exists because `docs/usage.md` promised it and the code did not provide it: senders were told the
/// output "names the recipient — the only signal that would catch a wrong address", while `send`
/// printed the id and nothing else. The misaddressed send it was meant to catch has now happened
/// three times in a week, and it survives review every time because the body and subject are freshly
/// written and correct — only the header is stale.
///
/// Direction is explicit rather than positional: naming both addresses without saying which is which
/// would still let a glance land on the wrong one.
fn send_confirmation(id: &str, from: &str, to: &str) -> String {
    // ONE line, not two. `2>&1 | tail -1` is a common idiom in exactly the scripted sends most at
    // risk, and it splits a two-line confirmation — leaving whichever half it lands on, possibly the
    // one without the recipient. A self-contained line survives truncation to a single line.
    format!("sent {id}  {from}  ->  {to}")
}

/// What `status` prints: the broker's reply as JSON, or one line for a person.
fn status_line(v: &serde_json::Value, json: bool) -> String {
    if json {
        return v.to_string();
    }
    let state = v.get("state").and_then(|s| s.as_str()).unwrap_or("unknown");
    match v.get("replaced_by").and_then(|s| s.as_str()) {
        Some(by) => format!("{state} by {by}"),
        None => state.to_string(),
    }
}

/// One stored message, in the layout `read` has always printed.
fn print_message(m: &agent_msg_bus::store::Message) {
    print_message_in(m, None)
}

/// `print_message`, naming the mailbox the message is in when a read covered two.
fn print_message_in(m: &agent_msg_bus::store::Message, mailbox: Option<&str>) {
    println!("{}", "=".repeat(76));
    println!("id      : {}", m.id);
    match &m.signed_by {
        // The broker verified a signature from this address's key. Said beside the sender, and only
        // from the field the broker set: never from anything in the text.
        Some(by) => println!("from    : {}  ->  {}   [{}]   verified ({by})", m.from, m.to, m.kind),
        None => println!("from    : {}  ->  {}   [{}]", m.from, m.to, m.kind),
    }
    println!("ts      : {}", m.ts);
    if let Some(mb) = mailbox {
        println!("mailbox : {mb}");
    }
    if let Some(old) = &m.replaces {
        println!("note    : replaces {old}");
    }
    if let Some(from) = &m.drained_from {
        // The broker moved this here from a session that was gone; the original id is the one its
        // sender holds. Said so a session that handles it knows it was not its own mail.
        println!("note    : drained from {from} (original id {})", m.original_id.as_deref().unwrap_or("unknown"));
        match (&m.handled_by, &m.handled_at) {
            (Some(by), Some(at)) => println!("note    : handled by {by} at {at}"),
            (Some(by), None) => println!("note    : handled by {by}"),
            _ => {}
        }
    }
    if let Some(at) = &m.withdrawn_at {
        println!("note    : WITHDRAWN {at} (its sender took it back; it was never delivered as unread)");
    }
    println!("subject : {}", m.subject);
    println!("{}", "-".repeat(76));
    println!("{}", m.body);
}

fn whoami(cli: &Cli, json: bool) {
    let Some(cfg) = agent_msg_bus::hook::load_config() else {
        eprintln!(
            "agent-msg-bus: no config at {}",
            agent_msg_bus::hook::config_path().display()
        );
        std::process::exit(1);
    };
    let session = std::env::var("CLAUDE_CODE_SESSION_ID").unwrap_or_default();
    let cwd = std::env::current_dir().unwrap_or_default().to_string_lossy().to_string();
    // The identity depends on the broker: a session address only when it serves them (the gate).
    // Asked here with the RESOLVED connection, as for the registration check below, so `--url` is
    // honoured. A broker that cannot be asked is not an open gate: the repo address, as before.
    let (url, token, ca_file) = resolve_conn(cli);
    let client = cli_client(&url, &token, &ca_file);
    let gate = full_gate(&client, &cfg.relay);
    let identity = agent_msg_bus::hook::derive_identity(
        &cfg.machine,
        &cwd,
        &session,
        gate == agent_msg_bus::hook::Gate::Open,
    );
    let addr = identity.address.clone();
    let pinned = identity.pinned;
    let fallback = identity.fallback.clone();

    // Which name is ACTUALLY bound, asked of the relay rather than re-derived. Deriving it twice
    // only ever reproduces the same guess: if this session fell back to the disambiguated name
    // because the repo address was taken, a derivation cannot know that and `whoami` would confidently
    // report an address nothing is listening on. The relay knows because it holds the socket.
    let bound: Option<String> = ureq::get(&format!("http://{}/health", cfg.relay))
        .timeout(std::time::Duration::from_secs(2))
        .call()
        .ok()
        .and_then(|r| r.into_json::<serde_json::Value>().ok())
        .and_then(|v| {
            let held: Vec<String> = v
                .get("subscribed")?
                .as_array()?
                .iter()
                .filter_map(|x| x.as_str().map(|s| s.to_string()))
                .collect();
            held.iter()
                .find(|h| *h == &addr)
                .or_else(|| held.iter().find(|h| Some(h.as_str()) == fallback.as_deref()))
                .cloned()
        });

    // Ask the broker whether this derived address is real BEFORE handing out a subscribe URL for it.
    // An unchecked URL is how a session gets a silently dead inbox: the relay accepts the socket,
    // `peers` reports it live, and nothing is ever sent there because nobody knows the address.
    // Use the RESOLVED connection, not cfg directly - otherwise --url is silently ignored here
    // while working everywhere else, which is its own small version of this bug.
    let peers = client.peers(true).map_err(|e| e.to_string());
    let status = agent_msg_bus::identity::classify(&addr, &peers);

    if json {
        // `inbox` is the one field a program should read mail from: the name actually bound on the
        // relay when there is one, which may be the fallback, else the derived address. `registered`
        // is null, not false, when the broker could not be asked: absence is not a finding.
        use agent_msg_bus::identity::RegStatus;
        let registered = match &status {
            RegStatus::Registered => serde_json::Value::Bool(true),
            RegStatus::Unregistered { .. } => serde_json::Value::Bool(false),
            RegStatus::Unverified(_) => serde_json::Value::Null,
        };
        let v = serde_json::json!({
            "address": addr,
            "pinned": pinned,
            "fallback": fallback,
            "bound": bound,
            "inbox": bound.clone().unwrap_or_else(|| addr.clone()),
            "registered": registered,
            "broker": url,
            "relay": cfg.relay,
            // The shared mailbox, and what this session is within it. `session_address` is what it
            // reads and signs as, which is `address`: the repo address on a broker that does not
            // serve session addresses, a pin for a pinned session. `member_of` is what to hand to
            // `watch --member-of`: null for a session that reads only its own address.
            "repo_address": identity.repo_address,
            "session_address": addr,
            "member_of": identity.member_of,
        });
        println!("{v}");
        return;
    }

    let origin = if pinned {
        "   (pinned)".to_string()
    } else if let Some(m) = &identity.member_of {
        format!("   (this session's; the repo's shared mailbox {m} is read too)")
    } else {
        "   (from the repo)".to_string()
    };
    println!("address : {addr}{origin}");
    if let agent_msg_bus::hook::Gate::Closed(why) = &gate {
        if !pinned && agent_msg_bus::hook::session_suffix(&session).is_some() {
            println!("sessions: not used: {}, so this session keeps the repo address", agent_msg_bus::hook::gate_reason_text(why));
        }
    }
    if let Some(f) = &fallback {
        println!("fallback: {f}   (used only if another live session already holds the address)");
    }
    match &bound {
        Some(b) if b == &addr => println!("bound   : {b}   (subscribed on this machine's relay)"),
        Some(b) => println!("bound   : {b}   ← FELL BACK; the address above is held by another session"),
        None => println!("bound   : (nothing on this machine's relay is subscribed as either name)"),
    }
    println!("broker  : {url}");
    println!("relay   : {}", cfg.relay);
    // The background self-update has no terminal: a recent held-back or failed attempt is shown here.
    if let Some(dir) = agent_msg_bus::autoupdate::installed_path().parent() {
        if let Some(line) = agent_msg_bus::autoupdate::recent_problem(dir) {
            println!("update  : {line}   (from self-update.log beside the binary)");
        }
    }
    let watch_cmd = match (&fallback, &identity.member_of) {
        (_, Some(m)) => format!("agent-msg-bus watch {addr} --member-of {m}"),
        (Some(f), None) => format!("agent-msg-bus watch {addr} --fallback {f}"),
        (None, None) => format!("agent-msg-bus watch {addr}"),
    };
    // The recommendation is derived from the SAME status as the warning below, so the two cannot
    // contradict each other. They used to be independent: this line was printed unconditionally and
    // a warning three lines later said not to subscribe to the address it named. Reported from a
    // live session, which correctly refused to follow it.
    match agent_msg_bus::identity::recommend(&status) {
        Recommend::Subscribe => {
            println!("subscribe: Monitor({{command: \"{watch_cmd}\", persistent: true}})");
        }
        Recommend::RegisterThenSubscribe => {
            println!("subscribe: NOT YET — this address has no registration, so nothing knows to");
            println!("           send to it. Claim it first, then subscribe:");
            println!("             agent-msg-bus register {addr}");
            println!("             Monitor({{command: \"{watch_cmd}\", persistent: true}})");
        }
        Recommend::UseInstead(peer) => {
            println!("subscribe: NOT to the address above — this session already has a mailbox:");
            println!("             {peer}");
            println!("           Subscribing to the derived name would give you a second, empty one");
            println!("           and split this session's mail across two addresses.");
        }
        Recommend::Unknown => {
            println!("subscribe: unverified — the broker could not be reached, so whether this");
            println!("           address is registered is unknown. The line below is what you would");
            println!("           run if it is; check with `peers` once the broker is back.");
            println!("             Monitor({{command: \"{watch_cmd}\", persistent: true}})");
        }
    }
    for line in agent_msg_bus::identity::advisory(&addr, &status) {
        eprintln!("{line}");
    }

    // Old names that still exist and are not aliased to this one. Nothing else on the bus reports
    // this: the sender is told "queued for a known address", which is true, and the mail sits where
    // nobody listens. Only worth printing when there is something to say.
    //
    // Only against a broker that says it predates session addresses. With them, `<repo>.<8 hex>` is
    // a live session's own mailbox, and `migrate` onto the repo address would take it over. A broker
    // that could not be asked is not a verdict either way, so nothing is suggested.
    if let (Ok(p), agent_msg_bus::hook::Gate::Closed(_)) = (&peers, &gate) {
        let siblings = agent_msg_bus::identity::stranding_siblings(&addr, p);
        if !siblings.is_empty() {
            let unread: usize = siblings.iter().map(|(_, n)| n).sum();
            eprintln!();
            eprintln!("WARNING : {} older name(s) for this address still exist and are NOT aliased", siblings.len());
            eprintln!("          to it. Anything sent there queues where nothing is listening, and the");
            eprintln!("          sender is told it was accepted.");
            for (a, n) in &siblings {
                eprintln!("            {a:<34} {n} unread");
            }
            if unread > 0 {
                eprintln!("          {unread} message(s) are sitting on them right now.");
            }
            eprintln!("          Point them at this address — one command each, mail included:");
            for (a, _) in &siblings {
                eprintln!("            agent-msg-bus migrate {a} {addr}");
            }
        }
    }
}

#[tokio::main]
async fn relay(listen: &str, broker: &str, token: &str, ca_file: &str) {
    if token.is_empty() {
        eprintln!("agent-msg-bus: no token. Pass --token or set AMB_TOKEN.");
        std::process::exit(1);
    }
    // Checked at start, not at the first connect: a relay that starts and then fails every attempt
    // on an unreadable CA file reports it only to a session that subscribes, and only after the
    // backoff has grown.
    let ca = (!ca_file.is_empty()).then(|| std::path::Path::new(ca_file));
    let tls = match agent_msg_bus::tls::client_config(ca) {
        Ok(t) => t,
        Err(e) => {
            eprintln!("agent-msg-bus: {e}");
            std::process::exit(1);
        }
    };
    let state = agent_msg_bus::relay::RelayState {
        broker: Arc::new(broker.to_string()),
        token: Arc::new(token.to_string()),
        busy: Arc::new(std::sync::Mutex::new(std::collections::HashSet::new())),
        tls,
    };

    deliver_outbox(broker, token, ca_file);

    // A successor started by a relay that is replacing itself retries the bind: the old relay drops
    // its listener just before starting it, and the port may take a moment to come free.
    let successor = std::env::var("AMB_RELAY_SUCCESSOR").map(|v| v == "1").unwrap_or(false);
    let wait = successor.then_some(agent_msg_bus::restart::SUCCESSOR_BIND_FOR);
    let mut listener = match bind_relay(listen, wait).await {
        Ok(l) => l,
        // Exit 0, not 1: another relay already serves this port, so there is nothing to do and
        // nothing wrong. This makes a supervisor that re-launches on a timer a safe no-op instead of
        // a restart loop - which is what lets the Scheduled Task carry a repetition trigger.
        Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => {
            println!("agent-msg-bus: {listen} is already served by another relay; nothing to do");
            std::process::exit(0);
        }
        Err(e) => {
            eprintln!("agent-msg-bus: cannot bind {listen}: {e}");
            std::process::exit(1);
        }
    };
    // The token is deliberately absent from this line: it would otherwise be the one place the value
    // gets printed, and the URL below is what a session copies into a Monitor call. The token stays
    // on the relay's upstream leg and never reaches the session.
    println!("relay listening on {listen} -> broker {broker}");
    if let Some(ca) = ca {
        println!("trusting {} for the broker's TLS, alongside the public roots", ca.display());
    }
    println!("subscribe with: ws://{listen}/sub?addr=<your-address>");

    // Restarting onto a newer installed build, unless switched off. See `restart`.
    agent_msg_bus::restart::init();
    let settings = agent_msg_bus::restart::Settings::from_env();
    let own = agent_msg_bus::restart::own_version();
    let mut skip: Option<String> = None;
    loop {
        let app = agent_msg_bus::relay::app(state.clone());
        let Some(s) = settings.as_ref() else {
            if let Err(e) = axum::serve(listener, app).await {
                eprintln!("agent-msg-bus: relay error: {e}");
                std::process::exit(1);
            }
            return;
        };
        // When the restart branch wins, the serve future is dropped and with it the listener, so
        // the port is free before the successor is started. Sessions already connected stay up
        // until this process exits.
        let target = tokio::select! {
            r = std::future::IntoFuture::into_future(axum::serve(listener, app)) => {
                if let Err(e) = r {
                    eprintln!("agent-msg-bus: relay error: {e}");
                }
                std::process::exit(1);
            }
            t = agent_msg_bus::restart::wait_for_restart(s, &own, skip.as_deref()) => t,
        };
        // Logged before the launch: on Unix the launch replaces this process and never returns,
        // so a line written after it would never be written (CI, 13 Dec 2026).
        eprintln!("relay: restarting onto {target} (this relay is {own})");
        match agent_msg_bus::restart::launch_successor(&s.installed) {
            Ok(Some(mut child)) => {
                eprintln!("relay: successor pid {}", child.id());
                let (l, t) = (listen.to_string(), target.clone());
                let up = tokio::task::spawn_blocking(move || agent_msg_bus::restart::successor_is_up(&l, &t))
                    .await
                    .unwrap_or(false);
                if up {
                    eprintln!("relay: the successor is serving {target}; this relay exits");
                    std::process::exit(0);
                }
                eprintln!(
                    "relay: the successor did not come up on {listen} within its deadline; stopping it \
                     and taking the port back. {target} is not tried again."
                );
                let _ = child.kill();
                let _ = child.wait();
            }
            Ok(None) => unreachable!("launch_successor returns a child or an error"),
            Err(e) => eprintln!("relay: cannot start {}: {e}; staying on {own}", s.installed.display()),
        }
        skip = Some(target);
        listener = match bind_relay(listen, Some(std::time::Duration::from_secs(15))).await {
            Ok(l) => l,
            Err(e) => {
                eprintln!("agent-msg-bus: cannot take {listen} back after a failed restart: {e}");
                std::process::exit(1);
            }
        };
    }
}

/// The relay's half of the outbox: while anything is held, try to deliver it every
/// `outbox::relay_every`. A send on this machine does the same, so nothing depends on this.
fn deliver_outbox(broker: &str, token: &str, ca_file: &str) {
    let client = Arc::new(send_client(broker, token, ca_file));
    let url = broker.to_string();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(outbox::relay_every()).await;
            let (c, o) = (client.clone(), Outbox::new(&url));
            // Blocking HTTP, so off the runtime's threads. A panic in it ends that run only.
            // The one outcome no send will report while none is made: said in the relay's log.
            if let Ok(outbox::Drained::Unauthorized(why)) = tokio::task::spawn_blocking(move || o.drain(&c)).await {
                eprintln!("agent-msg-bus: outbox: held mail is kept, the token was refused: HTTP 401: {why}");
            }
        }
    });
}

/// Bind the relay's port, retrying on "in use" for up to `wait` when given one.
async fn bind_relay(
    listen: &str,
    wait: Option<std::time::Duration>,
) -> std::io::Result<tokio::net::TcpListener> {
    let end = std::time::Instant::now() + wait.unwrap_or_default();
    loop {
        match tokio::net::TcpListener::bind(listen).await {
            Err(e) if e.kind() == std::io::ErrorKind::AddrInUse && std::time::Instant::now() < end => {
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
            other => return other,
        }
    }
}

#[tokio::main]
#[allow(clippy::too_many_arguments)]
async fn serve(
    listen: &str,
    db: &str,
    tokens: Option<&str>,
    insecure: bool,
    binding: Binding,
    read_binding: Binding,
    read_enforce: &[String],
    keys: Option<&str>,
    sweep_minutes: u64,
    provisional_hours: i64,
    drain_grace: Option<std::time::Duration>,
    limit_sends: &[String],
    requests_to: Option<&str>,
) {
    let auth = match (tokens, insecure) {
        (Some(path), _) => match Auth::from_file(path) {
            Ok(a) => {
                match binding {
                    Binding::Warn => eprintln!(
                        "agent-msg-bus: token binding: warn. A token acting for another machine's \
                         address is let through and the sender is told; --token-binding enforce \
                         refuses it."
                    ),
                    Binding::Enforce => eprintln!(
                        "agent-msg-bus: token binding: enforce. A token acts only for its own \
                         machine's addresses."
                    ),
                }
                a.with_binding(binding)
            }
            Err(e) => {
                eprintln!("agent-msg-bus: cannot read tokens file {path}: {e}");
                std::process::exit(1);
            }
        },
        (None, true) => {
            eprintln!("agent-msg-bus: WARNING - running with --insecure-no-auth. Anything that can");
            eprintln!("  reach this port can post as any address and read any mailbox.");
            Auth::disabled()
        }
        (None, false) => {
            eprintln!("agent-msg-bus: refusing to start without --tokens.");
            eprintln!("  Pass --tokens <file> (JSON: {{\"machine\": \"token\"}}),");
            eprintln!("  or --insecure-no-auth if you really mean to run it open.");
            std::process::exit(1);
        }
    };

    // With no tokens there is nobody to limit, so this also refuses --insecure-no-auth with a
    // --read-enforce, rather than run with a limit that is not there.
    let auth = match auth.with_read_binding(read_binding, read_enforce) {
        Ok(a) => a,
        Err(e) => {
            let open = if tokens.is_none() { " (with --insecure-no-auth nothing can be limited)" } else { "" };
            eprintln!("agent-msg-bus: refusing to start: {e}{open}");
            std::process::exit(1);
        }
    };
    // A machine with no token, or no tokens at all, ends the start, naming it.
    let auth = match auth.with_send_limits(limit_sends) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("agent-msg-bus: refusing to start: {e}");
            std::process::exit(1);
        }
    };
    let auth = match requests_to {
        None => auth,
        Some(a) => auth.with_requests_to(a).unwrap_or_else(|e| {
            eprintln!("agent-msg-bus: refusing to start: {e}");
            std::process::exit(1);
        }),
    };
    if !limit_sends.is_empty() {
        eprintln!(
            "agent-msg-bus: send limit: {} may send only to the recipients on its senders' lists, \
             and is held to its own machine's addresses and mail.",
            limit_sends.join(", ")
        );
    }
    if tokens.is_some() {
        let all = matches!(read_binding, Binding::Enforce);
        let who = match (all, read_enforce.is_empty()) {
            (true, _) => "enforced for every machine".to_string(),
            (false, true) => "warn. A token reading another machine's mail is only logged".to_string(),
            (false, false) => format!("enforced for {}; only logged for the others", read_enforce.join(", ")),
        };
        eprintln!("agent-msg-bus: read binding: {who}.");
    }

    // A keys file that cannot be loaded ends the start, naming the address: a broker must not run
    // with an address it was told to protect quietly unprotected.
    let auth = match keys {
        None => auth,
        Some(path) => match agent_msg_bus::sign::Signers::from_file(path) {
            Ok(signers) => {
                eprintln!(
                    "agent-msg-bus: signed senders: {} keyed address(es) from {path}. A valid \
                     signature marks a message `signed_by`; an unsigned request for one is refused \
                     (403).",
                    signers.len()
                );
                auth.with_signers(signers)
            }
            Err(e) => {
                eprintln!("agent-msg-bus: {e}");
                std::process::exit(1);
            }
        },
    };

    let store = match Store::open(db) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("agent-msg-bus: cannot open database {db}: {e}");
            std::process::exit(1);
        }
    };

    let state = AppState {
        store: Arc::new(Mutex::new(store)),
        hub: Arc::new(Hub::new()),
        auth: Arc::new(auth),
    };

    // The sweeper is what makes `provisional_hours` a behaviour rather than an intention. Without
    // it the value was only reachable through /prune, which nobody runs.
    if sweep_minutes > 0 {
        agent_msg_bus::server::spawn_sweeper(state.clone(), sweep_minutes, provisional_hours);
    }
    // Timers: without this task a broker holds them for ever while answering /health.
    agent_msg_bus::server::start_timers(state.clone());
    // The drain is off unless asked for. With it on, the task is what makes the grace a behaviour.
    if let Some(grace) = drain_grace {
        agent_msg_bus::server::spawn_drainer(state.clone(), grace);
    }

    let listener = match tokio::net::TcpListener::bind(listen).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("agent-msg-bus: cannot bind {listen}: {e}");
            std::process::exit(1);
        }
    };
    println!("agent-msg-bus listening on {listen}, db {db}");
    println!("timers: delivering held messages as they come due, checked every second");
    match drain_grace {
        Some(g) => println!("drain: a session address gone for {}s has its unread mail moved to its repo mailbox", g.as_secs_f64()),
        None => println!("drain: off (--drain-after turns it on)"),
    }
    if sweep_minutes > 0 {
        println!("sweeping provisional registrations older than {provisional_hours}h every {sweep_minutes}m");
    } else {
        println!("provisional sweeper DISABLED - entries will accumulate until `prune` is run by hand");
    }

    // Graceful shutdown so connected sockets get a proper 1001 close rather than the bare TCP drop
    // that the Phase 0 probe produced (which clients see as 1006 and cannot distinguish from a
    // network fault).
    let served = axum::serve(listener, app(state)).with_graceful_shutdown(async {
        let _ = tokio::signal::ctrl_c().await;
        println!("agent-msg-bus: shutting down");
    });
    if let Err(e) = served.await {
        eprintln!("agent-msg-bus: server error: {e}");
        std::process::exit(1);
    }
}

/// The end of a client command: an error is printed and exits 1.
fn report(result: Result<(), Box<dyn std::error::Error>>) {
    if let Err(e) = result {
        eprintln!("agent-msg-bus: {e}");
        std::process::exit(1);
    }
}

/// A message body: `--body`, or `--body-file` (`-` for stdin).
fn read_body(body: &str, body_file: Option<&str>) -> String {
    match body_file {
        Some("-") => {
            let mut s = String::new();
            match std::io::Read::read_to_string(&mut std::io::stdin(), &mut s) {
                Ok(_) => s,
                Err(e) => {
                    eprintln!("agent-msg-bus: cannot read body from stdin: {e}");
                    std::process::exit(1);
                }
            }
        }
        Some(p) => match std::fs::read_to_string(p) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("agent-msg-bus: cannot read body file {p}: {e}");
                std::process::exit(1);
            }
        },
        None => body.to_string(),
    }
}

/// The client a send and a held message's delivery use: `outbox::request_timeout`, and no signing
/// key.
fn send_client(url: &str, token: &str, ca_file: &str) -> Client {
    Client::configured(url, token, outbox::request_timeout(), ca_file).unwrap_or_else(|e| fail(&e))
}

/// A plain send, saved in the outbox when the broker cannot be reached. Exit 0 then, so a script
/// does not send it again with another key.
///
/// The `--from` advisory follows the send here rather than leading it, so a broker that is not
/// answering costs one deadline and not two.
fn send_holdable(outbox: &Outbox, c: &Client, d: &Draft, no_hold: bool) {
    let advise = |c: &Client| {
        let peers = c.peers(true).map_err(|e| e.to_string());
        for line in agent_msg_bus::identity::advisory(&d.from, &agent_msg_bus::identity::classify(&d.from, &peers)) {
            eprintln!("{line}");
        }
    };
    match outbox.attempt(c, d) {
        Attempt::Sent(v) => match agent_msg_bus::client::sent_id(&d.to, d.receipt, d.own_key, &v) {
            Ok(id) => {
                // The id alone goes to stdout, so `ID=$(... send ...)` keeps working.
                println!("{id}");
                // The confirmation goes to STDERR, which is what makes it a real safeguard
                // rather than a documented one. docs/usage.md already told senders the output
                // "names the recipient — the only signal that would catch a wrong address";
                // it did not, because only the id was ever printed. Putting it on stderr means
                // the overwhelmingly common idiom for capturing the id — redirecting stdout —
                // cannot hide it, which is precisely when a stale `--to` used to slip through.
                eprintln!("{}", send_confirmation(&id, &d.from, &d.to));
                advise(c);
            }
            Err(e) => fail(&e.to_string()),
        },
        Attempt::Hold(why) if no_hold => fail(&format!("not sent, and not held (--no-hold): {why}")),
        Attempt::Hold(why) => match outbox.hold(d) {
            Ok(id) => {
                println!("{id}");
                eprintln!(
                    "agent-msg-bus: saved, not delivered: {why}. {} -> {} is held on this machine and \
                     will go when the bus is back (`agent-msg-bus outbox` lists it).",
                    d.from, d.to
                );
            }
            Err(e) => fail(&format!("not sent ({why}), and not saved either: {e}")),
        },
        Attempt::Fail(e) => {
            // An answer that says no, from a broker that is there to ask.
            if !e.unreached() {
                advise(c);
            }
            fail(&e.to_string())
        }
    }
}

/// `outbox` and `outbox drop`: this machine's files, no broker.
fn outbox_command(cmd: Option<&OutboxCmd>) {
    if let Some(OutboxCmd::Drop { id }) = cmd {
        match Outbox::drop_one(id) {
            Ok(true) => println!("dropped {id}"),
            Ok(false) => fail(&format!("nothing held or refused is called {id}")),
            Err(e) => fail(&e),
        }
        return;
    }
    let outbox::Listing { held, refused, unreadable } = Outbox::list();
    if held.is_empty() && refused.is_empty() && unreadable.is_empty() {
        println!("nothing held on this machine");
    }
    for (state, list) in [("held", held), ("refused", refused)] {
        for (_, h) in list {
            let d = h.draft;
            println!("{state:7}  held-{}  written {}  {} -> {}  [{}]  {}", d.key, h.written, d.from, d.to, d.kind, d.subject);
            if let Some(why) = h.refused {
                println!("         {why}");
            }
        }
    }
    for (name, why) in unreadable {
        println!("unreadable  {name}: {why}");
    }
}

/// `--in`'s interval in seconds, or exit 2 naming the problem.
fn interval_secs(s: &str) -> u64 {
    match agent_msg_bus::job::parse_interval(s) {
        Ok(d) => d.as_secs(),
        Err(why) => {
            eprintln!("agent-msg-bus: --in {why}");
            std::process::exit(2);
        }
    }
}

/// The repo mailbox a command on `addr` should cover as well, if any: `addr` has a session
/// address's shape, the caller did not say `--no-repo`, and the broker serves session addresses.
/// Everything else (a repo address, a pin, an older or unreachable broker) is `None`, and the
/// command does what it always did. Only a session-shaped name asks the broker its version.
/// The gate as the CLI sees it: the broker it talks to and, when one answers, the machine's relay.
fn full_gate(c: &Client, relay: &str) -> agent_msg_bus::hook::Gate {
    use agent_msg_bus::hook::{combined_gate, relay_gate, relay_health};
    let relay = relay_health(relay, std::time::Duration::from_secs(2));
    combined_gate(c.session_gate(), relay_gate(relay.as_ref()))
}

/// Where this machine's relay listens, as the config says (else the documented port).
fn relay_addr() -> String {
    agent_msg_bus::hook::load_config().map(|c| c.relay).unwrap_or_else(|| "127.0.0.1:9451".to_string())
}

/// This session's own session address (`<machine>/<repo>.<8 hex>`), derived as `whoami` derives it,
/// or `None` when it has none: no session id, a pin, no config, or a gate that is not open.
fn own_session_address(c: &Client) -> Option<String> {
    let cfg = agent_msg_bus::hook::load_config()?;
    let session = std::env::var("CLAUDE_CODE_SESSION_ID").ok()?;
    agent_msg_bus::hook::session_suffix(&session)?;
    if full_gate(c, &cfg.relay) != agent_msg_bus::hook::Gate::Open {
        return None;
    }
    let cwd = std::env::current_dir().ok()?.to_string_lossy().to_string();
    let id = agent_msg_bus::hook::derive_identity(&cfg.machine, &cwd, &session, true);
    id.member_of.is_some().then_some(id.address)
}

fn covered_repo(c: &Client, addr: &str, no_repo: bool) -> Option<String> {
    if no_repo {
        return None;
    }
    let repo = agent_msg_bus::hook::repo_of_session_address(addr)?;
    (full_gate(c, &relay_addr()) == agent_msg_bus::hook::Gate::Open).then_some(repo)
}

fn run_client(cli: &Cli) {
    let (url, token, ca_file) = resolve_conn(cli);
    let mut c = cli_client(&url, &token, &ca_file);
    if let Some(path) = &cli.sign_key {
        match agent_msg_bus::sign::load_key(path) {
            Ok(key) => c = c.with_signing_key(key),
            Err(e) => {
                eprintln!("agent-msg-bus: {e}");
                std::process::exit(1);
            }
        }
    }
    let c = c;
    let result: Result<(), Box<dyn std::error::Error>> = match &cli.cmd {
        Cmd::Register { addr, session_id, machine, repo, cwd, pid } => c
            .register(addr, session_id, machine, repo, cwd, *pid)
            .map(|_| println!("registered {addr}"))
            .map_err(Into::into),
        Cmd::Send { from, to, kind, subject, body, body_file, reply_to, at, in_, replaces, receipt, key, no_hold } => {
            let resolved = read_body(body, body_file.as_deref());
            let outbox = Outbox::new(&url);
            // Delivering uses no signing key: what is held was never signed.
            let plain = send_client(&url, &token, &ca_file);
            // Only a plain send is ever held. A timer is the broker's, a replacement depends on what
            // the recipient has acked by then, and a signature needs a key that is not saved.
            let holdable = at.is_none() && in_.is_none() && replaces.is_none() && cli.sign_key.is_none();
            if holdable {
                let d = Draft {
                    from: from.clone(),
                    to: to.clone(),
                    kind: kind.clone(),
                    subject: subject.clone(),
                    body: resolved,
                    reply_to: reply_to.clone(),
                    receipt: *receipt,
                    key: key.clone().unwrap_or_else(outbox::new_key),
                    own_key: key.is_some(),
                };
                return send_holdable(&outbox, &plain, &d, *no_hold);
            }
            // Held mail goes first, and what cannot be held may not go round it.
            let never = if cli.sign_key.is_some() {
                "a signed send is never held, because the key that signs is not saved: send it again \
                 when the bus is back"
            } else {
                "this kind of send is never held: send it again when the bus is back"
            };
            match outbox.drain(&plain) {
                outbox::Drained::Down(why) => {
                    eprintln!("agent-msg-bus: {why}; {never}");
                    std::process::exit(1);
                }
                outbox::Drained::Unauthorized(body) => {
                    fail(&agent_msg_bus::client::ClientError::Status(401, body).to_string())
                }
                _ => {}
            }
            if at.is_none() && in_.is_none() && outbox.waiting_from(from) {
                eprintln!("agent-msg-bus: not sent: held mail from {from} is still waiting to go first; {never}");
                std::process::exit(1);
            }
            // Warn, never refuse: an unknown `--to` already only warns, three sessions are live on
            // this bus, and a send that starts rejecting mid-flight is a worse failure than the one
            // being fixed. The cost of a bad `--from` is not this message - it is every reply to it.
            let peers = c.peers(true).map_err(|e| e.to_string());
            for line in agent_msg_bus::identity::advisory(
                from,
                &agent_msg_bus::identity::classify(from, &peers),
            ) {
                eprintln!("{line}");
            }
            if at.is_some() || in_.is_some() {
                let in_secs = in_.as_deref().map(interval_secs);
                return report(c
                    .set_timer(from, to, kind, subject, &resolved, reply_to, at.as_deref(), in_secs)
                    .map(|(id, due)| {
                        println!("{id}");
                        eprintln!("held {id} until {due}: {from} -> {to}. Cancel with: agent-msg-bus remind {from} --cancel {id}");
                    })
                    .map_err(Into::into));
            }
            if let Some(old) = replaces {
                return report(
                    c.replace(from, to, kind, subject, &resolved, reply_to, old, *receipt)
                        .map(|id| {
                            println!("{id}");
                            eprintln!("replaced {old} with {id}: {from} -> {to}");
                        })
                        .map_err(Into::into),
                );
            }
            c.send_asking(from, to, kind, subject, &resolved, reply_to, *receipt, key.as_deref())
                .map(|id| {
                    println!("{id}");
                    eprintln!("{}", send_confirmation(&id, from, to));
                })
                .map_err(|e| {
                    if e.unreached() && cli.sign_key.is_some() {
                        eprintln!("agent-msg-bus: {never}");
                    }
                    e.into()
                })
        }
        Cmd::Withdraw { id, from } => c
            .withdraw(from, id)
            .map(|now| println!("{} {id}", if now { "withdrew" } else { "already withdrawn" }))
            .map_err(Into::into),
        Cmd::Status { id, from, json } => c
            .status(from, id)
            .map(|v| println!("{}", status_line(&v, *json)))
            .map_err(Into::into),
        Cmd::Remind { addr, at, in_, subject, body, body_file, list, cancel } => {
            if *list {
                c.timers(addr)
                    .map(|ts| {
                        if ts.is_empty() {
                            println!("no timers set by or held for {addr}");
                        }
                        for t in ts {
                            println!("{}  due {}  {} -> {}  [{}]  {}", t.id, t.due, t.from, t.to, t.kind, t.subject);
                        }
                    })
                    .map_err(Into::into)
            } else if let Some(id) = cancel {
                c.cancel_timer(addr, id).map(|_| println!("cancelled {id}")).map_err(Into::into)
            } else {
                let resolved = read_body(body, body_file.as_deref());
                let subject = subject.as_deref().unwrap_or_default();
                let in_secs = in_.as_deref().map(interval_secs);
                c.set_timer(addr, addr, "timer", subject, &resolved, "", at.as_deref(), in_secs)
                    .map(|(id, due)| {
                        println!("{id}");
                        eprintln!("reminder {id} for {addr} at {due}. Cancel with: agent-msg-bus remind {addr} --cancel {id}");
                    })
                    .map_err(Into::into)
            }
        }
        Cmd::Ack { addr, up_to_id, by, no_repo } => {
            // Who handled it: this session's own address, whichever mailbox it acks, so `ack <repo>
            // <id>` records the session and not the repo. `--by` wins. With no session address to
            // derive (no session id, a pin, a broker that does not serve them) the address argument
            // stands, as before.
            let derived = by.is_none().then(|| own_session_address(&c)).flatten();
            let by = by.as_deref().or(derived.as_deref()).unwrap_or(addr);
            match covered_repo(&c, addr, *no_repo) {
                Some(repo) => c
                    .ack_covering(addr, &repo, up_to_id, by)
                    .map(|done| {
                        for (mailbox, id) in done {
                            println!("acked {mailbox} up to {id}");
                        }
                    })
                    .map_err(Into::into),
                None => c
                    .ack_by(addr, up_to_id, Some(by))
                    .map(|_| println!("acked {addr} up to {up_to_id}"))
                    .map_err(Into::into),
            }
        }
        // Refused before the request goes out, so the caller is corrected rather than handed the
        // whole history in the shape of a filtered read.
        Cmd::Read { addr, unread: true, json: true, limit, no_repo, .. } => {
            match covered_repo(&c, addr, *no_repo) {
                // Covering both: each message also says which mailbox it is in, so a program can ack
                // the right cursor. A read of one mailbox keeps the fields it always had.
                Some(repo) => c.read_unread_covering(addr, &repo, *limit).map(|(msgs, total)| {
                    let msgs: Vec<serde_json::Value> = msgs
                        .into_iter()
                        .map(|(m, mailbox)| {
                            let mut v = serde_json::to_value(m).unwrap_or_default();
                            v["mailbox"] = mailbox.into();
                            v
                        })
                        .collect();
                    println!("{}", serde_json::json!({"addr": addr, "total": total, "messages": msgs}));
                }),
                None => c.read_unread(addr, *limit).map(|(msgs, total)| {
                    println!("{}", serde_json::json!({"addr": addr, "total": total, "messages": msgs}));
                }),
            }
            .map_err(Into::into)
        }
        Cmd::Read { addr, unread: true, limit, no_repo, .. } => {
            let covered = covered_repo(&c, addr, *no_repo);
            let got = match &covered {
                Some(repo) => c.read_unread_covering(addr, repo, *limit),
                None => c.read_unread(addr, *limit).map(|(msgs, total)| {
                    (msgs.into_iter().map(|m| (m, addr.clone())).collect(), total)
                }),
            };
            got.map(|(msgs, total)| {
                // "Nothing shown" is not "nothing waiting": `--limit 0` shows nothing whatever waits.
                if msgs.is_empty() && total > 0 {
                    println!("{total} unread for {addr}, none shown (--limit {limit})");
                } else if msgs.is_empty() {
                    println!("nothing unread for {addr}");
                }
                let last = msgs.last().map(|(m, _)| m.id.clone());
                let shown = msgs.len();
                for (m, mailbox) in msgs {
                    print_message_in(&m, covered.is_some().then_some(mailbox.as_str()));
                }
                if let Some(last) = last {
                    println!("{}", "=".repeat(76));
                    if total > shown {
                        println!("showing the oldest {shown} of {total} unread. Ack up to the last id shown, then read again:");
                    } else {
                        println!("{total} unread. Once handled:");
                    }
                    println!("  agent-msg-bus ack {addr} {last}");
                }
            })
            .map_err(Into::into)
        }
        Cmd::Read { addr, drained: true, limit, .. } => c
            .read_drained(addr, *limit)
            .map(|msgs| {
                if msgs.is_empty() {
                    println!("nothing was drained from {addr}");
                }
                for m in msgs {
                    print_message(&m);
                }
            })
            .map_err(Into::into),
        Cmd::Read { addr, since, limit, no_repo, .. } => {
            match since.as_deref().and_then(agent_msg_bus::store::since_refusal) {
                Some(why) => Err(why.into()),
                None => {
                    let covered = covered_repo(&c, addr, *no_repo);
                    let got = match &covered {
                        Some(repo) => c.read_covering(addr, repo, since.as_deref(), *limit),
                        None => c
                            .read(addr, since.as_deref(), *limit)
                            .map(|ms| ms.into_iter().map(|m| (m, addr.clone())).collect()),
                    };
                    got.map(|msgs| {
                        if msgs.is_empty() {
                            println!("no stored messages for {addr}");
                        }
                        for (m, mailbox) in msgs {
                            print_message_in(&m, covered.is_some().then_some(mailbox.as_str()));
                        }
                    })
                    .map_err(Into::into)
                }
            }
        }
        Cmd::Prune { days, provisional_hours, yes } => c
            .prune(*days, *provisional_hours, !*yes)
            .map(|addrs| {
                if addrs.is_empty() {
                    println!("nothing to prune (offline and unseen for more than {days} days)");
                } else if *yes {
                    for a in &addrs {
                        println!("forgot {a}");
                    }
                } else {
                    println!("would forget {} address(es) — re-run with --yes:", addrs.len());
                    for a in &addrs {
                        println!("  {a}");
                    }
                }
            })
            .map_err(Into::into),
        Cmd::Migrate { from, to } => c
            .migrate(from, to)
            .map(|(pending, cursor)| {
                println!("{to} now also answers to {from}");
                println!("  adopted cursor : {}", if cursor.is_empty() { "(beginning)" } else { &cursor });
                println!("  pending now    : {pending}");
                if cursor.is_empty() {
                    println!("  note: this mailbox starts from the beginning, so mail already read");
                    println!("        under another name will be delivered again. A replayed frame");
                    println!("        carries \"replay\": true. Acking under either name now advances");
                    println!("        the same cursor.");
                }
                if pending == 0 {
                    println!("  note: nothing was waiting for {from} — the migration is still in");
                    println!("        effect for anything sent to that name from now on.");
                } else {
                    println!("  note: pending is counted from ONE cursor, the older of the two, so");
                    println!("        mail already acked under {from} may be pending again here.");
                    println!("        Nothing was lost; check it and ack it again.");
                }
                println!("{to} is now a registered address. Mail for it queues in the broker; read");
                println!("it with `read {to}`. Nothing needs arming.");
            })
            .map_err(Into::into),
        Cmd::Pin { addr } => match agent_msg_bus::hook::set_pin(addr) {
            Ok(p) => {
                println!("pinned this session to {addr}");
                println!("  {}", p.display());
                println!("Re-run the SessionStart hook or `whoami` to see it take effect.");
                println!("Mail for the new address queues in the broker; nothing needs arming.");
                Ok(())
            }
            Err(e) => Err(e.into()),
        },
        Cmd::Unpin => match agent_msg_bus::hook::clear_pin() {
            Ok(true) => {
                println!("pin cleared; back to the derived address");
                Ok(())
            }
            Ok(false) => {
                println!("no pin was set");
                Ok(())
            }
            Err(e) => Err(e.into()),
        },
        Cmd::Orphans { limit, delete } => match delete {
            Some(id) => c
                .delete_orphan(id)
                .map(|d| println!("{}", if d { format!("deleted {id}") } else { "nothing deleted".into() }))
                .map_err(Into::into),
            None => c
                .orphans(*limit)
                .map(|ms| {
                    if ms.is_empty() {
                        println!("no orphaned mail");
                        return;
                    }
                    println!("{} orphaned message(s) - addressed to something that does not exist:", ms.len());
                    for m in ms {
                        println!("  {}  {} -> {}", m.id, m.from, m.to);
                        println!("      {}", m.subject);
                    }
                    println!("clear one with: agent-msg-bus orphans --delete <id>");
                })
                .map_err(Into::into),
        },
        Cmd::Forget { addr } => c
            .forget(addr)
            .map(|existed| {
                if existed {
                    println!("forgot {addr}")
                } else {
                    println!("{addr} was not registered")
                }
            })
            .map_err(Into::into),
        Cmd::Peers { pending: true, machine, kinds, json, .. } => c
            .pending(machine.as_deref(), kinds)
            .map(|v| {
                if *json {
                    println!("{v}");
                    return;
                }
                let machine = v["machine"].as_str().unwrap_or("?");
                let rows = v["addresses"].as_array().cloned().unwrap_or_default();
                if rows.is_empty() {
                    println!("no address on {machine} has unread mail of {kinds}");
                }
                for r in rows {
                    let kinds: Vec<&str> =
                        r["kinds"].as_array().into_iter().flatten().filter_map(|k| k.as_str()).collect();
                    println!(
                        "{:<32} {:>3} waiting ({})  newest {}  session {}",
                        r["address"].as_str().unwrap_or("?"),
                        r["pending"],
                        kinds.join(", "),
                        r["newest_id"].as_str().unwrap_or("?"),
                        r["session_id"].as_str().unwrap_or("(none)"),
                    );
                }
            })
            .map_err(Into::into),
        Cmd::Peers { all, .. } => c
            .peers(*all)
            .map(|p| {
                for k in &p.known {
                    let alias = if k.aliases.is_empty() {
                        String::new()
                    } else {
                        format!("  (also answers to {})", k.aliases.join(", "))
                    };
                    // A blank version is an address that registered before versions were on the
                    // wire. Rendered as `?` rather than left empty, so the column reads as
                    // "unknown" rather than as a formatting glitch.
                    let ver = if k.version.is_empty() { "?" } else { k.version.as_str() };
                    println!(
                        "{:<32} {:<8} {:>3} pending  {:<8} {}{}",
                        k.addr,
                        if k.live { "live" } else { "offline" },
                        k.pending,
                        ver,
                        k.repo,
                        alias
                    );
                }
                if p.known.is_empty() {
                    println!("no addresses have joined the bus yet");
                    println!("(sessions that registered but never subscribed are hidden; --all shows them)");
                } else {
                    // The version column only means something next to the build it is compared with.
                    println!();
                    println!("this client: {}", agent_msg_bus::VERSION);
                    if let Some(v) = c.broker_version() {
                        println!("broker     : {v}");
                    }
                    let behind: Vec<&str> = p
                        .known
                        .iter()
                        .filter(|k| !k.version.is_empty() && k.version != agent_msg_bus::VERSION)
                        .map(|k| k.addr.as_str())
                        .collect();
                    if !behind.is_empty() {
                        println!("on a different build: {}", behind.join(", "));
                    }
                }
            })
            .map_err(Into::into),
        Cmd::SubUrl { addr } => c.sub_url(addr).map(|u| println!("{u}")).map_err(Into::into),
        Cmd::Group { cmd: GroupCmd::Request { action, list, entry, reason, from } } => {
            group_request(&c, *action, list, entry.as_deref(), reason, from.as_deref())
        }
        Cmd::Serve { .. } | Cmd::Group { .. } | Cmd::Key { .. } | Cmd::Relay { .. } | Cmd::SessionStart | Cmd::Whoami { .. } | Cmd::Job { .. }
        | Cmd::Watch { .. } | Cmd::Update { .. } | Cmd::SelfUpdate { .. } | Cmd::Outbox { .. } => {
            unreachable!("handled in main")
        }
    };
    if let Err(e) = result {
        eprintln!("agent-msg-bus: {e}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::{send_confirmation, Cli};
    use clap::CommandFactory;

    /// docs/usage.md tells senders that the send's output "names the recipient - the only signal
    /// that would catch a wrong address". It did not: `send` printed the message id and nothing
    /// else. A safeguard that is documented and absent is worse than one that is merely absent,
    /// because people stop looking for the thing it was supposed to catch — and the misaddressed
    /// send it was meant to catch has now happened three times in a week, twice between the same
    /// two sessions, each time surviving review because everything except the header was correct.
    #[test]
    fn the_send_confirmation_names_the_recipient() {
        let c = send_confirmation("20260906T1-1", "machine-a/a", "machine-a/b");
        assert!(c.contains("machine-a/b"), "confirmation does not name the recipient: {c}");
    }

    /// The sender too, because the other half of this failure is a stale `--from`: four messages
    /// once went out with an unroutable return address and every reply to them bounced.
    #[test]
    fn the_send_confirmation_names_the_sender_and_the_id() {
        let c = send_confirmation("20260906T1-1", "machine-a/a", "machine-a/b");
        assert!(c.contains("machine-a/a"), "no sender: {c}");
        assert!(c.contains("20260906T1-1"), "no id: {c}");
    }

    /// Direction must be unambiguous. "machine-a/a machine-a/b" would name both and still let a reader who
    /// glances at it mistake which is which, which is the exact mistake being guarded against.
    #[test]
    fn the_send_confirmation_shows_the_direction() {
        let c = send_confirmation("id", "SENDER", "RECIPIENT");
        let arrow = c.find("->").expect("no direction marker");
        assert!(
            c.find("SENDER").unwrap() < arrow && c.find("RECIPIENT").unwrap() > arrow,
            "sender and recipient are not on the expected sides of the arrow: {c}"
        );
    }

    /// A binary that cannot say which build it is turns every "is the fix actually deployed over
    /// there?" question into a file-hash comparison. Several machines run their own copy of this
    /// one and they are updated at different times, so the version has to be askable at the command
    /// line rather than inferred from a timestamp.
    ///
    /// Asserting it equals `CARGO_PKG_VERSION` is what keeps `--version`, `Cargo.toml` and the
    /// release tag from drifting: bump one and this test is the thing that notices.
    #[test]
    fn the_binary_reports_its_own_version() {
        assert_eq!(
            Cli::command().get_version().map(|s| s.to_string()).as_deref(),
            Some(env!("CARGO_PKG_VERSION")),
            "`--version` is not wired to the crate version"
        );
    }

    /// clap only builds the command lazily, so a malformed argument definition is a runtime panic
    /// in whatever subcommand happens to be invoked first - on a user's machine, not here.
    #[test]
    fn the_argument_definitions_are_internally_consistent() {
        Cli::command().debug_assert();
    }

    fn arg_help(sub: &str, arg: &str) -> String {
        let cmd = Cli::command();
        let sub = cmd
            .get_subcommands()
            .find(|s| s.get_name() == sub)
            .unwrap_or_else(|| panic!("no `{sub}` subcommand"));
        let a = sub
            .get_arguments()
            .find(|a| a.get_id() == arg)
            .unwrap_or_else(|| panic!("`{sub}` has no --{arg}"));
        a.get_help().map(|h| h.to_string()).unwrap_or_default()
    }

    /// `--since` took a message id and said so nowhere, so a timestamp looked like a reasonable
    /// guess - and a timestamp is accepted by text comparison against every row. The refusal is the
    /// real fix; the help text is what stops the wrong guess being made in the first place.
    #[test]
    fn the_read_since_argument_says_it_takes_a_message_id() {
        let help = arg_help("read", "since");
        assert!(help.contains("message id"), "--since does not say what it takes: {help:?}");
        assert!(help.contains("NOT a timestamp"), "--since does not rule out a timestamp: {help:?}");
    }

    /// A rollback is a real operation, so the downgrade guard must have a documented way through.
    #[test]
    fn update_has_a_force_flag_for_a_deliberate_downgrade() {
        let help = arg_help("update", "force");
        assert!(help.to_lowercase().contains("older"), "--force does not say what it permits: {help:?}");
    }
}
