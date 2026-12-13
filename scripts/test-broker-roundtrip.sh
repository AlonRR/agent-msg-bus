#!/usr/bin/env bash
# Tests for broker-roundtrip.sh, against the REAL broker on a loopback port. `cargo test` runs this
# on Linux (tests/release_scripts.rs) and passes the built binary as AMB_REAL_BIN; on its own:
#   AMB_REAL_BIN=target/debug/agent-msg-bus bash scripts/test-broker-roundtrip.sh
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
RT="$HERE/broker-roundtrip.sh"
: "${AMB_REAL_BIN:?set AMB_REAL_BIN to the built agent-msg-bus}"
export AMB_CLI="$AMB_REAL_BIN"

PASS=0
FAIL=0
check() { if "${@:2}"; then PASS=$((PASS + 1)); else FAIL=$((FAIL + 1)); echo "  FAIL: $1"; fi; }
is() { [ "$1" = "$2" ]; }
has() { case $1 in *"$2"*) return 0 ;; esac; return 1; }
lacks() { ! has "$@"; }

W=$(mktemp -d)
PIDS=""
trap 'for p in $PIDS; do kill "$p" 2> /dev/null; done; rm -rf "$W"' EXIT
port() { python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])'; }
# start_broker <name> [serve flags...]: sets URL
start_broker() {
  local name=$1 p
  shift
  p=$(port)
  "$AMB_REAL_BIN" serve --listen "127.0.0.1:$p" --db "$W/$name.db" "$@" > "$W/$name.log" 2>&1 &
  PIDS="$PIDS $!"
  URL="http://127.0.0.1:$p"
  for _ in $(seq 1 50); do
    (exec 3<>"/dev/tcp/127.0.0.1/$p") 2> /dev/null && return 0
    sleep 0.2
  done
  echo "  SETUP: broker $name did not come up"
}
run() { OUT=$(AMB_URL=$URL "$@" 2>&1); RC=$?; }

echo "a working broker: send, read, ack and forget between two addresses"
start_broker open --insecure-no-auth
run "$RT" testhost
check "exit 0 ($OUT)" is "$RC" 0
check "says ok and the id" has "$OUT" "ROUNDTRIP ok sent="
check "one line" is "$(printf '%s\n' "$OUT" | wc -l | tr -d ' ')" 1
run "$AMB_REAL_BIN" peers
check "both addresses are forgotten" lacks "$OUT" "amb-selftest"
run "$RT" testhost
check "a second run passes too ($OUT)" is "$RC" 0

echo "the URL can come from the swap script's smoke settings"
OUT=$(env -u AMB_URL AMB_SMOKE_HEALTH="${URL#http://}" "$RT" testhost 2>&1); RC=$?
check "exit 0 ($OUT)" is "$RC" 0

echo "no broker at the address fails, naming the step"
URL="http://127.0.0.1:$(port)"
run "$RT" testhost
check "exit 1" is "$RC" 1
check "names the step" has "$OUT" "step=register"
check "one line" is "$(printf '%s\n' "$OUT" | wc -l | tr -d ' ')" 1

echo "a wrong token fails, and the token is not printed"
GOOD="tk-$RANDOM-$RANDOM-$RANDOM"   # made at run time
BAD="tk-$RANDOM-$RANDOM-$RANDOM"
printf '{"testhost": "%s"}\n' "$GOOD" > "$W/tokens.json"
with_token() { local t=$1; shift; AMB_TOKEN=$t run "$@"; }
start_broker auth --tokens "$W/tokens.json" --token-binding enforce
with_token "$GOOD" "$RT" testhost
check "the right token passes ($OUT)" is "$RC" 0
with_token "$BAD" "$RT" testhost
check "the wrong token fails" is "$RC" 1
check "the token is not in the output" lacks "$OUT" "$BAD"
with_token "$GOOD" "$RT" otherhost
check "a token for another machine's addresses fails ($OUT)" is "$RC" 1

echo "a broker that answers but cannot take a write fails"
python3 - "$W/ro.py" << 'PY'
import sys
open(sys.argv[1], "w").write('''import http.server, sys
class H(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200); self.end_headers(); self.wfile.write(b'{"ok":true}')
    def do_POST(self):
        self.send_response(500); self.end_headers(); self.wfile.write(b"read-only database")
    def log_message(self, *a): pass
http.server.HTTPServer(("127.0.0.1", int(sys.argv[1])), H).serve_forever()
''')
PY
RO=$(port)
python3 "$W/ro.py" "$RO" &
PIDS="$PIDS $!"
for _ in $(seq 1 50); do (exec 3<>"/dev/tcp/127.0.0.1/$RO") 2> /dev/null && break; sleep 0.1; done
URL="http://127.0.0.1:$RO"
run "$RT" testhost
check "exit 1 ($OUT)" is "$RC" 1
check "names a step" has "$OUT" "ROUNDTRIP fail step="

echo "no machine given is a usage error"
OUT=$("$RT" 2>&1); RC=$?
check "exit 64" is "$RC" 64

echo
echo "$((PASS + FAIL)) checks, $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ] && [ "$PASS" -gt 0 ]
