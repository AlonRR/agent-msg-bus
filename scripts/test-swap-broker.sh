#!/usr/bin/env bash
# Tests for swap-broker.sh. `cargo test` runs this on Linux (tests/swap_broker.rs); it also runs on
# its own: `bash scripts/test-swap-broker.sh`.
#
# Each case builds a throwaway broker host in a temp directory:
#   - fake broker builds: a script that answers `--version`, and on `serve` runs a small HTTP server
#     whose /health reports a version, so the test can tell which build is actually serving;
#   - a fake systemctl that runs whatever binary is installed at AMB_BIN, as systemd would;
#   - a data directory holding all three database files, each with distinct content.
# Then it runs the real script and checks what is on disk, what the service manager was asked to do,
# and what /health says, read independently of the script's own health check.
set -uo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
SWAP="$HERE/swap-broker.sh"

PY=""
for c in python3 python; do
  if command -v "$c" > /dev/null && "$c" -c 'import http.server' 2> /dev/null; then PY=$(command -v "$c"); break; fi
done
[ -n "$PY" ] || { echo "test-swap-broker: needs python3 for the fake broker"; exit 1; }

PASS=0
FAIL=0
T=""
# A host's directory is removed by done_host; this covers a run that stops before it gets there.
trap '[ -z "$T" ] || rm -rf "$T"' EXIT
check() { # check <what is being claimed> <command...>; a failure shows what the script last printed
  if "${@:2}"; then PASS=$((PASS + 1)); return; fi
  FAIL=$((FAIL + 1)); echo "  FAIL: $1"
  [ -z "${OUT:-}" ] || printf '%s\n' "$OUT" | sed 's/^/    | /'
}

# --- the fake host ---------------------------------------------------------------------------------

new_host() {
  T=$(mktemp -d); export T
  PORT=$("$PY" -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
  mkdir -p "$T/bin" "$T/data" "$T/incoming"
  cat > "$T/fake_broker.py" << 'PYEOF'
import http.server, json, sys
version, port = sys.argv[1], int(sys.argv[2])
class H(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/health":
            self.send_error(404)
            return
        body = json.dumps({"ok": True, "role": "broker", "version": version}, separators=(",", ":")).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def log_message(self, *args):
        pass
http.server.HTTPServer(("127.0.0.1", port), H).serve_forever()
PYEOF
  cat > "$T/systemctl" << EOF
#!/usr/bin/env bash
# Fake systemctl: the unit is "\$AMB_BIN serve", tracked by a pid file.
echo "\$*" >> "$T/systemctl.log"
pidf="$T/service.pid"
running() { [ -f "\$pidf" ] && kill -0 "\$(cat "\$pidf")" 2> /dev/null; }
case "\$1" in
  start) running && exit 0
         "\$AMB_BIN" serve < /dev/null >> "$T/service.log" 2>&1 &
         echo \$! > "\$pidf"
         # What /proc/<pid>/cmdline and \`systemctl cat\` would show. A test sets <name>.once to
         # make the NEXT start differ (a flag or a unit line changed under the swap).
         mkdir -p "$T/proc/4242"
         if [ -e "$T/cmdline.once" ]; then mv "$T/cmdline.once" "$T/proc/4242/cmdline"
         else printf 'agent-msg-bus\\0serve\\0--token-binding\\0enforce\\0' > "$T/proc/4242/cmdline"; fi
         if [ -e "$T/unit.once" ]; then mv "$T/unit.once" "$T/unit.txt"; fi
         exit 0 ;;
  stop) if running; then
          kill "\$(cat "\$pidf")"
          for _ in \$(seq 1 50); do running || break; sleep 0.1; done
        fi
        rm -f "\$pidf"
        exit 0 ;;
  is-active) running ;;
  show) echo 4242 ;;
  cat) cat "$T/unit.txt" ;;
  reset-failed) exit 0 ;;
  *) exit 1 ;;
esac
EOF
  chmod +x "$T/systemctl"
  printf 'main database\n' > "$T/data/bus.db"
  printf 'recent commits not yet checkpointed\n' > "$T/data/bus.db-wal"
  printf 'shared memory index\n' > "$T/data/bus.db-shm"
  printf '[Service]\nExecStart=/usr/local/bin/agent-msg-bus serve --token-binding enforce\n' > "$T/unit.txt"
  export AMB_PROC="$T/proc"
  export AMB_BIN="$T/bin/agent-msg-bus" AMB_DATA="$T/data" AMB_UNIT=fake.service
  export AMB_HEALTH="127.0.0.1:$PORT" AMB_WAIT=4 SYSTEMCTL="$T/systemctl"
}

# make_build <path> <version it reports> [cannot-run | serves:<version>]
# `touch $T/broken-<version>` makes that build's `serve` exit at once, from then on, and
# `touch $T/slow-<version>` makes it take a second to answer.
make_build() {
  local path=$1 v=$2 how=${3:-ok} served=$2
  case $how in serves:*) served=${how#serves:} ;; esac
  cat > "$path" << EOF
#!/usr/bin/env bash
case "\$1" in
  --version)
    if [ "$how" = cannot-run ]; then
      echo "agent-msg-bus: /lib/x86_64-linux-gnu/libc.so.6: version 'GLIBC_2.99' not found" >&2
      exit 1
    fi
    echo "agent-msg-bus $v" ;;
  serve)
    shift; listen=""; db=""
    while [ \$# -gt 0 ]; do
      case "\$1" in --listen) listen=\$2; shift 2 ;; --db) db=\$2; shift 2 ;; *) shift ;; esac
    done
    if [ -n "\$db" ]; then
      # A rehearsal on a copy of the database: \`touch \$T/rehearsal-broken-<v>\` makes the build fail on it,
      # and \`touch \$T/rejects-<v>\` makes it refuse a database 0.0.2 has already opened (a downgrade that fails).
      [ -e "$T/rehearsal-broken-$v" ] && exit 1
      if [ -e "$T/rejects-$v" ] && grep -q "opened by 0.0.2" "\$db"; then exit 1; fi
      echo "opened by $v" >> "\$db"
      exec "$PY" "$T/fake_broker.py" "$served" "\${listen##*:}"
    fi
    [ -e "$T/writes-$v" ] && echo "mail accepted by $v" >> "$T/data/bus.db"
    [ -e "$T/broken-$v" ] && exit 1
    [ -e "$T/slow-$v" ] && sleep 1
    exec "$PY" "$T/fake_broker.py" "$served" "$PORT" ;;
esac
EOF
  chmod +x "$path"
}

# make_real_build <path>: a build that IS the real broker (AMB_REAL_BIN), serving on the test port.
# The fakes above speak Python's HTTP; this is the only case that checks the script's own /health
# probe against what the broker actually sends.
make_real_build() {
  cat > "$1" << EOF
#!/usr/bin/env bash
case "\$1" in
  --version) exec "$AMB_REAL_BIN" --version ;;
  serve) exec "$AMB_REAL_BIN" serve --listen "127.0.0.1:$PORT" --db "$T/data/bus.db" --insecure-no-auth ;;
esac
EOF
  chmod +x "$1"
}

# The host before a swap: 0.0.1 installed and serving.
host_on_001() {
  new_host
  make_build "$AMB_BIN" 0.0.1
  "$SYSTEMCTL" start "$AMB_UNIT"
  wait_for_version 0.0.1 || echo "  SETUP: the old build never came up"
  : > "$T/systemctl.log"
}

served_version() {
  "$PY" -c 'import json, sys, urllib.request
print(json.load(urllib.request.urlopen("http://127.0.0.1:%s/health" % sys.argv[1], timeout=2))["version"])' "$PORT" 2> /dev/null
}
wait_for_version() {
  for _ in $(seq 1 40); do [ "$(served_version)" = "$1" ] && return 0; sleep 0.1; done
  return 1
}
version_of() { "$1" --version 2> /dev/null | awk '{ print $2 }'; }
sha_of() { sha256sum "$1" | cut -c1-64; }
swap() { # swap <new build> [sha]; sets OUT and RC
  OUT=$("$SWAP" "$1" "${2:-$(sha_of "$1")}" 2>&1)
  RC=$?
}
done_host() {
  "$SYSTEMCTL" stop "$AMB_UNIT" > /dev/null 2>&1
  rm -rf "$T"
}
is() { [ "$1" = "$2" ]; }
has() { case $1 in *"$2"*) return 0 ;; esac; return 1; }
lacks() { ! has "$@"; }
same() { cmp -s "$1" "$2"; }
nothing_was_touched() {
  check "exit 1" is "$RC" 1
  check "no stop was issued" lacks "$(cat "$T/systemctl.log")" stop
  check "0.0.1 is still installed" is "$(version_of "$AMB_BIN")" 0.0.1
  check "no staged copy left" test ! -e "$AMB_BIN.new"
  check "no backup made" test ! -e "$AMB_DATA/backup-pre-0.0.2"
  check "0.0.1 still serves" is "$(served_version)" 0.0.1
}

# --- cases -----------------------------------------------------------------------------------------

echo "a good build is swapped in, and /health reports it"
host_on_001
cp -a "$AMB_DATA" "$T/data-before"
make_build "$T/incoming/agent-msg-bus" 0.0.2
swap "$T/incoming/agent-msg-bus"
check "exit 0 ($OUT)" is "$RC" 0
check "0.0.2 is installed" is "$(version_of "$AMB_BIN")" 0.0.2
check "0.0.2 serves" is "$(served_version)" 0.0.2
check "0.0.1 kept as the rollback binary" is "$(version_of "$AMB_BIN.pre-0.0.2")" 0.0.1
for f in bus.db bus.db-wal bus.db-shm; do
  check "backup holds $f, unchanged" same "$T/data-before/$f" "$AMB_DATA/backup-pre-0.0.2/$f"
done
check "no staged copy left" test ! -e "$AMB_BIN.new"
check "stopped, then started" is "$(cut -d' ' -f1 "$T/systemctl.log" | grep -E '^(stop|start)$' | tr '\n' ' ')" "stop start "
done_host

echo "a wrong checksum changes nothing"
host_on_001
make_build "$T/incoming/agent-msg-bus" 0.0.2
swap "$T/incoming/agent-msg-bus" 0000000000000000000000000000000000000000000000000000000000000000
nothing_was_touched
check "says the sha is wrong" has "$OUT" "sha256"
done_host

echo "a build this host cannot run changes nothing"
host_on_001
make_build "$T/incoming/agent-msg-bus" 0.0.2 cannot-run
swap "$T/incoming/agent-msg-bus"
nothing_was_touched
check "points at glibc" has "$OUT" "glibc"
done_host

echo "a rollback name already taken changes nothing"
host_on_001
make_build "$T/incoming/agent-msg-bus" 0.0.2
mkdir "$AMB_DATA/backup-pre-0.0.2"
swap "$T/incoming/agent-msg-bus"
check "exit 1" is "$RC" 1
check "no stop was issued" lacks "$(cat "$T/systemctl.log")" stop
check "0.0.1 is still installed" is "$(version_of "$AMB_BIN")" 0.0.1
check "names the taken path" has "$OUT" "backup-pre-0.0.2 already exists"
done_host

echo "no database where AMB_DATA points changes nothing"
host_on_001
make_build "$T/incoming/agent-msg-bus" 0.0.2
rm "$AMB_DATA/bus.db"
swap "$T/incoming/agent-msg-bus"
check "exit 1" is "$RC" 1
check "no stop was issued" lacks "$(cat "$T/systemctl.log")" stop
check "says where it looked" has "$OUT" "no bus.db"
done_host

echo "a build that never comes up is rolled back"
host_on_001
make_build "$T/incoming/agent-msg-bus" 0.0.2
touch "$T/broken-0.0.2"
swap "$T/incoming/agent-msg-bus"
check "exit 1 ($OUT)" is "$RC" 1
check "0.0.1 is installed again" is "$(version_of "$AMB_BIN")" 0.0.1
check "0.0.1 serves again" is "$(served_version)" 0.0.1
check "the failed build is kept" is "$(version_of "$AMB_BIN.failed-0.0.2")" 0.0.2
check "the rollback name is free again" test ! -e "$AMB_BIN.pre-0.0.2"
check "the database copy is kept" test -e "$AMB_DATA/backup-pre-0.0.2/bus.db"
check "says ROLLED BACK" has "$OUT" "ROLLED BACK"
check "the start limit is cleared just before the old build starts" \
  is "$(grep -A1 '^reset-failed' "$T/systemctl.log" | sed -n 2p | cut -d' ' -f1)" start
done_host

echo "a build that answers with another version is rolled back"
host_on_001
make_build "$T/incoming/agent-msg-bus" 0.0.2 serves:0.0.9
swap "$T/incoming/agent-msg-bus"
check "exit 1 ($OUT)" is "$RC" 1
check "0.0.1 is installed again" is "$(version_of "$AMB_BIN")" 0.0.1
check "0.0.1 serves again" is "$(served_version)" 0.0.1
check "names what it saw" has "$OUT" "version 0.0.9"
done_host

echo "when neither build comes up, it asks for a person and says how to restore the database"
host_on_001
make_build "$T/incoming/agent-msg-bus" 0.0.2
touch "$T/broken-0.0.2" "$T/broken-0.0.1"
swap "$T/incoming/agent-msg-bus"
check "exit 2 ($OUT)" is "$RC" 2
check "0.0.1 is back in place" is "$(version_of "$AMB_BIN")" 0.0.1
check "says NEEDS A PERSON" has "$OUT" "NEEDS A PERSON"
check "the restore removes the WAL first" has "$OUT" "rm -f $AMB_DATA/bus.db-wal $AMB_DATA/bus.db-shm && cp -a $AMB_DATA/backup-pre-0.0.2/. $AMB_DATA/"
done_host

# --- the unattended-update additions (docs/broker-auto-update.md): each is off unless asked for -----

# A smoke command the tests hand to the script: it logs its phase, and fails when asked to.
use_smoke() {
  export AMB_SMOKE_CMD='echo "$AMB_SMOKE_PHASE $AMB_SMOKE_HEALTH $AMB_SMOKE_VERSION" >> "$T/smoke.log"; [ ! -e "$T/smoke-fail-$AMB_SMOKE_PHASE" ]'
}
phases() { cut -d' ' -f1 "$T/smoke.log" 2> /dev/null | tr '\n' ' '; }
last_line() { printf '%s\n' "$1" | tail -n 1; }
no_scratch_left() { [ -z "$(find "$AMB_DATA" -maxdepth 1 -name '.rehearsal*' 2> /dev/null)" ]; }
unset_extras() { unset AMB_REHEARSE AMB_ASSERT_UNCHANGED AMB_SMOKE_CMD AMB_KEEP; }

echo "the last line is one machine-readable result, whatever the outcome"
host_on_001
make_build "$T/incoming/agent-msg-bus" 0.0.2
swap "$T/incoming/agent-msg-bus"
check "swapped: ($(last_line "$OUT"))" has "$(last_line "$OUT")" 'AMB-RESULT status=swapped exit=0 from=0.0.1 to=0.0.2 '
check "names the database copy" has "$(last_line "$OUT")" "backup=$AMB_DATA/backup-pre-0.0.2 "
done_host
host_on_001
make_build "$T/incoming/agent-msg-bus" 0.0.2
swap "$T/incoming/agent-msg-bus" 0000000000000000000000000000000000000000000000000000000000000000
check "refused: ($(last_line "$OUT"))" has "$(last_line "$OUT")" 'AMB-RESULT status=refused exit=1 '
check "the reason is in it" has "$(last_line "$OUT")" 'reason="sha256 of '
done_host
host_on_001
make_build "$T/incoming/agent-msg-bus" 0.0.2
touch "$T/broken-0.0.2"
swap "$T/incoming/agent-msg-bus"
check "rolled back: ($(last_line "$OUT"))" has "$(last_line "$OUT")" 'AMB-RESULT status=rolled-back exit=1 from=0.0.1 to=0.0.2 '
done_host
host_on_001
make_build "$T/incoming/agent-msg-bus" 0.0.2
touch "$T/broken-0.0.2" "$T/broken-0.0.1"
swap "$T/incoming/agent-msg-bus"
check "needs a person: ($(last_line "$OUT"))" has "$(last_line "$OUT")" 'AMB-RESULT status=needs-person exit=2 '
done_host

echo "the rehearsal on a copy is off unless AMB_REHEARSE=1"
host_on_001
use_smoke
make_build "$T/incoming/agent-msg-bus" 0.0.2
swap "$T/incoming/agent-msg-bus"
check "exit 0 ($OUT)" is "$RC" 0
check "only the post-swap check ran" is "$(phases)" "postswap "
check "result says no rehearsal" has "$(last_line "$OUT")" 'rehearsal=off'
unset_extras
done_host

echo "a rehearsal proves the new build on a copy, then the old build on the migrated copy"
host_on_001
use_smoke
export AMB_REHEARSE=1
cp -a "$AMB_DATA" "$T/data-before"
make_build "$T/incoming/agent-msg-bus" 0.0.2
swap "$T/incoming/agent-msg-bus"
check "exit 0 ($OUT)" is "$RC" 0
check "new on the copy, old on the migrated copy, then the real swap" is "$(phases)" "rehearsal-new rehearsal-old postswap "
check "the rehearsal ran on its own port, not the broker's" lacks "$(grep '^rehearsal-new' "$T/smoke.log")" "$AMB_HEALTH"
check "the smoke command was told the version it expects" has "$(grep '^rehearsal-new' "$T/smoke.log")" " 0.0.2"
check "the old build was held to its own version" has "$(grep '^rehearsal-old' "$T/smoke.log")" " 0.0.1"
check "the real database was not opened by the rehearsal" same "$T/data-before/bus.db" "$AMB_DATA/backup-pre-0.0.2/bus.db"
check "no scratch copy left behind" no_scratch_left
check "result says rehearsal passed" has "$(last_line "$OUT")" 'rehearsal=passed'
unset_extras
done_host

echo "a new build that fails on the copy aborts before the swap, and the old broker keeps serving"
host_on_001
use_smoke
export AMB_REHEARSE=1
cp -a "$AMB_DATA" "$T/data-before"
make_build "$T/incoming/agent-msg-bus" 0.0.2
touch "$T/rehearsal-broken-0.0.2"
swap "$T/incoming/agent-msg-bus"
check "exit 1 ($OUT)" is "$RC" 1
check "0.0.1 is still installed" is "$(version_of "$AMB_BIN")" 0.0.1
check "0.0.1 serves again" is "$(served_version)" 0.0.1
check "no rollback binary was made" test ! -e "$AMB_BIN.pre-0.0.2"
check "no staged copy left" test ! -e "$AMB_BIN.new"
check "the production database is as it was" same "$T/data-before/bus.db" "$AMB_DATA/bus.db"
check "no scratch copy left behind" no_scratch_left
check "says it was the rehearsal" has "$OUT" "rehearsal"
check "result is aborted" has "$(last_line "$OUT")" 'status=aborted exit=1'
check "the unit was started again after the stop" is "$(cut -d' ' -f1 "$T/systemctl.log" | grep -E '^(stop|start)$' | tr '\n' ' ')" "stop start "
unset_extras
done_host

echo "an old build that cannot open the migrated copy aborts before the swap (the rollback is proven first)"
host_on_001
use_smoke
export AMB_REHEARSE=1
make_build "$T/incoming/agent-msg-bus" 0.0.2
touch "$T/rejects-0.0.1"
swap "$T/incoming/agent-msg-bus"
check "exit 1 ($OUT)" is "$RC" 1
check "0.0.1 is still installed and serves" is "$(version_of "$AMB_BIN")$(served_version)" 0.0.10.0.1
check "the new build was tried first" is "$(phases)" "rehearsal-new "
check "says the old build" has "$OUT" "old build"
check "no scratch copy left behind" no_scratch_left
unset_extras
done_host

echo "a failing smoke command on the rehearsal aborts before the swap"
host_on_001
use_smoke
export AMB_REHEARSE=1
make_build "$T/incoming/agent-msg-bus" 0.0.2
touch "$T/smoke-fail-rehearsal-new"
swap "$T/incoming/agent-msg-bus"
check "exit 1 ($OUT)" is "$RC" 1
check "0.0.1 is still installed and serves" is "$(version_of "$AMB_BIN")$(served_version)" 0.0.10.0.1
check "the rehearsal stopped at the failing phase" is "$(phases)" "rehearsal-new "
unset_extras
done_host

echo "an abort waits for the old broker to answer again, however slowly it starts"
host_on_001
export AMB_REHEARSE=1
make_build "$T/incoming/agent-msg-bus" 0.0.2
touch "$T/rehearsal-broken-0.0.2" "$T/slow-0.0.1"
swap "$T/incoming/agent-msg-bus"
check "exit 1 ($OUT)" is "$RC" 1
check "0.0.1 answers when the script has ended" is "$(served_version)" 0.0.1
check "result is aborted" has "$(last_line "$OUT")" 'status=aborted exit=1'
unset_extras
done_host

echo "an abort after which the old broker does not answer asks for a person"
host_on_001
export AMB_REHEARSE=1
make_build "$T/incoming/agent-msg-bus" 0.0.2
touch "$T/rehearsal-broken-0.0.2" "$T/broken-0.0.1"
swap "$T/incoming/agent-msg-bus"
check "exit 2 ($OUT)" is "$RC" 2
check "says NEEDS A PERSON" has "$OUT" "NEEDS A PERSON"
check "the result line says so" has "$(last_line "$OUT")" 'status=needs-person exit=2'
check "0.0.1 is still the installed binary" is "$(version_of "$AMB_BIN")" 0.0.1
unset_extras
done_host

echo "the command line and the unit text must be the same after the swap (AMB_ASSERT_UNCHANGED=1)"
host_on_001
export AMB_ASSERT_UNCHANGED=1
make_build "$T/incoming/agent-msg-bus" 0.0.2
swap "$T/incoming/agent-msg-bus"
check "unchanged: exit 0 ($OUT)" is "$RC" 0
check "result says asserts passed" has "$(last_line "$OUT")" 'asserts=passed'
unset_extras
done_host
host_on_001
export AMB_ASSERT_UNCHANGED=1
make_build "$T/incoming/agent-msg-bus" 0.0.2
printf 'agent-msg-bus\0serve\0--token-binding\0enforce\0--drain-after\0' > "$T/cmdline.once"
swap "$T/incoming/agent-msg-bus"
check "a flag added by the new start: rolled back, exit 1 ($OUT)" is "$RC" 1
check "0.0.1 is installed again and serves" is "$(version_of "$AMB_BIN")$(served_version)" 0.0.10.0.1
check "says the command line changed" has "$OUT" "command line"
check "result says asserts failed" has "$(last_line "$OUT")" 'asserts=failed'
unset_extras
done_host
host_on_001
export AMB_ASSERT_UNCHANGED=1
make_build "$T/incoming/agent-msg-bus" 0.0.2
printf '[Service]\nExecStart=/usr/local/bin/agent-msg-bus serve --token-binding warn\n' > "$T/unit.once"
swap "$T/incoming/agent-msg-bus"
check "a changed unit: rolled back, exit 1 ($OUT)" is "$RC" 1
check "0.0.1 is installed again" is "$(version_of "$AMB_BIN")" 0.0.1
check "says the unit changed" has "$OUT" "unit"
unset_extras
done_host
host_on_001
export AMB_ASSERT_UNCHANGED=1
make_build "$T/incoming/agent-msg-bus" 0.0.2
rm "$T/proc/4242/cmdline"
swap "$T/incoming/agent-msg-bus"
check "a command line that cannot be read refuses before the stop" is "$RC" 1
check "no stop was issued" lacks "$(cat "$T/systemctl.log")" stop
check "says the command line" has "$OUT" "command line"
unset_extras
done_host

echo "a smoke command that fails after the swap rolls back, and runs again on the old build"
host_on_001
use_smoke
make_build "$T/incoming/agent-msg-bus" 0.0.2
touch "$T/smoke-fail-postswap"
swap "$T/incoming/agent-msg-bus"
check "exit 1 ($OUT)" is "$RC" 1
check "0.0.1 is installed again and serves" is "$(version_of "$AMB_BIN")$(served_version)" 0.0.10.0.1
check "the smoke command ran after the swap, then after the rollback" is "$(phases)" "postswap postrollback "
check "the failed build is kept" is "$(version_of "$AMB_BIN.failed-0.0.2")" 0.0.2
check "result is rolled-back" has "$(last_line "$OUT")" 'status=rolled-back exit=1'
check "result says smoke failed" has "$(last_line "$OUT")" 'smoke=failed'
unset_extras
done_host
host_on_001
use_smoke
make_build "$T/incoming/agent-msg-bus" 0.0.2
touch "$T/smoke-fail-postswap" "$T/smoke-fail-postrollback"
swap "$T/incoming/agent-msg-bus"
check "an old build that answers /health but cannot write needs a person: exit 2 ($OUT)" is "$RC" 2
check "result is needs-person" has "$(last_line "$OUT")" 'status=needs-person exit=2'
unset_extras
done_host

echo "on exit 2 the database as the new build left it is kept as postswap-<v>"
host_on_001
make_build "$T/incoming/agent-msg-bus" 0.0.2
touch "$T/writes-0.0.2" "$T/broken-0.0.2" "$T/broken-0.0.1"
swap "$T/incoming/agent-msg-bus"
check "exit 2" is "$RC" 2
check "the copy holds what the new build wrote" has "$(cat "$AMB_DATA/postswap-0.0.2/bus.db")" "mail accepted by 0.0.2"
check "the pre-swap backup does not" lacks "$(cat "$AMB_DATA/backup-pre-0.0.2/bus.db")" "mail accepted"
check "all three files were copied" test -e "$AMB_DATA/postswap-0.0.2/bus.db-wal" -a -e "$AMB_DATA/postswap-0.0.2/bus.db-shm"
check "says where it is" has "$OUT" "$AMB_DATA/postswap-0.0.2"
check "the result line names it" has "$(last_line "$OUT")" "postswap=$AMB_DATA/postswap-0.0.2"
done_host
host_on_001
make_build "$T/incoming/agent-msg-bus" 0.0.2
touch "$T/broken-0.0.2"
swap "$T/incoming/agent-msg-bus"
check "a clean rollback makes no postswap copy" test ! -e "$AMB_DATA/postswap-0.0.2"
done_host
host_on_001
make_build "$T/incoming/agent-msg-bus" 0.0.2
mkdir "$AMB_DATA/postswap-0.0.2"
swap "$T/incoming/agent-msg-bus"
check "an existing postswap name refuses, like the other rollback names" has "$OUT" "postswap-0.0.2 already exists"
check "no stop was issued" lacks "$(cat "$T/systemctl.log")" stop
done_host

echo "retention keeps the newest AMB_KEEP backups and rollback binaries, by version, only after a good swap"
stock_old_copies() {
  for v in 0.0.3 0.0.4 0.0.9 0.0.10; do
    mkdir "$AMB_DATA/backup-pre-$v"; printf 'x\n' > "$AMB_DATA/backup-pre-$v/bus.db"
    make_build "$AMB_BIN.pre-$v" "$v"
  done
  mkdir "$AMB_DATA/backup-pre-keepme" "$AMB_DATA/postswap-0.0.1"
  make_build "$AMB_BIN.failed-0.0.4" 0.0.4
}
host_on_001
stock_old_copies
export AMB_KEEP=3
make_build "$T/incoming/agent-msg-bus" 0.0.20
swap "$T/incoming/agent-msg-bus"
check "exit 0 ($OUT)" is "$RC" 0
check "the two oldest backups are gone" test ! -e "$AMB_DATA/backup-pre-0.0.3" -a ! -e "$AMB_DATA/backup-pre-0.0.4"
check "the newest three are kept, 0.0.10 above 0.0.9 by version" test -d "$AMB_DATA/backup-pre-0.0.9" -a -d "$AMB_DATA/backup-pre-0.0.10" -a -d "$AMB_DATA/backup-pre-0.0.20"
check "the two oldest rollback binaries are gone" test ! -e "$AMB_BIN.pre-0.0.3" -a ! -e "$AMB_BIN.pre-0.0.4"
check "the newest three rollback binaries are kept" test -e "$AMB_BIN.pre-0.0.9" -a -e "$AMB_BIN.pre-0.0.10" -a -e "$AMB_BIN.pre-0.0.20"
check "a failed build, a postswap copy and an odd name are never touched" test -e "$AMB_BIN.failed-0.0.4" -a -d "$AMB_DATA/postswap-0.0.1" -a -d "$AMB_DATA/backup-pre-keepme"
check "says what it removed" has "$OUT" "removed $AMB_DATA/backup-pre-0.0.3"
unset_extras
done_host
host_on_001
stock_old_copies
make_build "$T/incoming/agent-msg-bus" 0.0.20
swap "$T/incoming/agent-msg-bus"
check "without AMB_KEEP nothing is removed" test -d "$AMB_DATA/backup-pre-0.0.3" -a -e "$AMB_BIN.pre-0.0.3"
done_host
host_on_001
stock_old_copies
export AMB_KEEP=3
make_build "$T/incoming/agent-msg-bus" 0.0.20
touch "$T/broken-0.0.20"
swap "$T/incoming/agent-msg-bus"
check "a rolled-back swap removes nothing" test -d "$AMB_DATA/backup-pre-0.0.3" -a -e "$AMB_BIN.pre-0.0.3"
unset_extras
done_host
host_on_001
export AMB_KEEP=three
make_build "$T/incoming/agent-msg-bus" 0.0.2
swap "$T/incoming/agent-msg-bus"
check "a keep count that is not a number refuses before anything is touched" is "$RC" 1
check "no stop was issued" lacks "$(cat "$T/systemctl.log")" stop
unset_extras
done_host

echo "AMB_ENFORCE_WINDOW=1 refuses a swap that would start outside the run window"
host_on_001
export AMB_ENFORCE_WINDOW=1 AMB_WINDOW_NOW="2026-12-13 21:30"
make_build "$T/incoming/agent-msg-bus" 0.0.2
swap "$T/incoming/agent-msg-bus"
nothing_was_touched
check "says the window is closed" has "$OUT" "WINDOW closed"
unset AMB_ENFORCE_WINDOW AMB_WINDOW_NOW
done_host
host_on_001
export AMB_ENFORCE_WINDOW=1 AMB_WINDOW_NOW="2026-12-13 12:00"
make_build "$T/incoming/agent-msg-bus" 0.0.2
swap "$T/incoming/agent-msg-bus"
check "inside the window it swaps ($OUT)" is "$RC" 0
unset AMB_ENFORCE_WINDOW AMB_WINDOW_NOW
done_host
host_on_001
export AMB_WINDOW_NOW="2026-12-13 23:30"
make_build "$T/incoming/agent-msg-bus" 0.0.2
swap "$T/incoming/agent-msg-bus"
check "without AMB_ENFORCE_WINDOW the clock is not looked at ($OUT)" is "$RC" 0
unset AMB_WINDOW_NOW
done_host

if [ -n "${AMB_REAL_BIN:-}" ]; then
  echo "the real broker: the script reads its /health, and copies the database it wrote"
  new_host
  rm -f "$AMB_DATA"/bus.db*
  make_real_build "$AMB_BIN"
  "$SYSTEMCTL" start "$AMB_UNIT"
  REAL_V=$(version_of "$AMB_REAL_BIN")
  wait_for_version "$REAL_V" || echo "  SETUP: the real broker never came up"
  : > "$T/systemctl.log"
  make_real_build "$T/incoming/agent-msg-bus"
  swap "$T/incoming/agent-msg-bus"
  check "exit 0 ($OUT)" is "$RC" 0
  check "the real broker serves again" is "$(served_version)" "$REAL_V"
  check "the database it wrote was copied" test -s "$AMB_DATA/backup-pre-$REAL_V/bus.db"
  done_host
else
  echo "SKIPPED the real-broker case: AMB_REAL_BIN is not set (cargo test sets it)"
fi

echo
echo "$((PASS + FAIL)) checks, $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ] && [ "$PASS" -gt 0 ]
