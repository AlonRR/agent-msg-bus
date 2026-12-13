#!/usr/bin/env bash
# Can the PREVIOUS release's binary open a database the CURRENT build has written to, and work on it?
# That is what makes the automatic rollback of a broker update (docs/broker-auto-update.md) a binary
# swap and nothing more. Run by CI (job `downgrade`) and by hand.
#
#   scripts/downgrade-check.sh <current binary> <previous release's binary>
#
# Steps, on a fresh database in a temp directory, on loopback, with --insecure-no-auth:
#   1. the CURRENT build serves it; a round trip passes; one more message is left unread
#   2. the PREVIOUS build serves the same file: it must report its own version, hold the unread message,
#      and pass the round trip, with its own client
#   3. the CURRENT build serves it again (the roll-forward): it must see what the previous one wrote
# Exit 0 on success; 1 with the failing step; 64 usage.
# Needs bash and python3 (a free port). Uses scripts/broker-roundtrip.sh.
set -uo pipefail
[ $# -eq 2 ] || { echo "usage: $0 <current binary> <previous binary>" >&2; exit 64; }
HERE=$(cd "$(dirname "$0")" && pwd)
NEW=$(readlink -f "$1") OLD=$(readlink -f "$2")
W=$(mktemp -d)
PID=""
trap '[ -z "$PID" ] || kill "$PID" 2> /dev/null; rm -rf "$W"' EXIT
fail() { echo "DOWNGRADE-CHECK FAIL: $*"; [ -f "$W/serve.log" ] && tail -n 20 "$W/serve.log"; exit 1; }
PORT=$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')
export AMB_URL="http://127.0.0.1:$PORT"

serve() { # serve <binary>: starts it on the shared database and waits for the port
  "$1" serve --listen "127.0.0.1:$PORT" --db "$W/bus.db" --insecure-no-auth > "$W/serve.log" 2>&1 &
  PID=$!
  for _ in $(seq 1 100); do (exec 3<>"/dev/tcp/127.0.0.1/$PORT") 2> /dev/null && return 0; sleep 0.2; done
  fail "$1 did not start"
}
stop() { kill "$PID" 2> /dev/null; wait "$PID" 2> /dev/null; PID=""; }
health_json() { exec 3<>"/dev/tcp/127.0.0.1/$PORT"; printf 'GET /health HTTP/1.0\r\n\r\n' >&3; cat <&3; }
roundtrip() { # roundtrip <binary> <step>
  local out
  out=$(AMB_CLI="$1" "$HERE/broker-roundtrip.sh" downgrade-test) || fail "$2: $out"
  echo "$2: $out"
}

echo "current: $("$NEW" --version)   previous: $("$OLD" --version)"
serve "$NEW"
roundtrip "$NEW" "1. current build, round trip"
"$NEW" register downgrade-test/left --machine downgrade-test > /dev/null || fail "register"
"$NEW" register downgrade-test/sender --machine downgrade-test > /dev/null || fail "register"
"$NEW" send --from downgrade-test/sender --to downgrade-test/left --subject left --body "written by the current build" > /dev/null || fail "send"
stop

serve "$OLD"
got=$(health_json)
case $got in *"\"version\":\"$("$OLD" --version | awk '{print $2}')\""*) ;; *) fail "the previous build does not report its own version: $got" ;; esac
unread=$("$OLD" read downgrade-test/left --unread --json) || fail "the previous build cannot read: $unread"
case $unread in *"written by the current build"*) ;; *) fail "the previous build does not see the message the current build stored: $unread" ;; esac
roundtrip "$OLD" "2. previous build on the database the current build wrote"
"$OLD" send --from downgrade-test/sender --to downgrade-test/left --subject left --body "written by the previous build" > /dev/null || fail "the previous build cannot send"
stop

serve "$NEW"
unread=$("$NEW" read downgrade-test/left --unread --json) || fail "roll-forward: $unread"
case $unread in *"written by the previous build"*"written by the current build"* | *"written by the current build"*"written by the previous build"*) ;; *) fail "roll-forward: both messages should be unread: $unread" ;; esac
roundtrip "$NEW" "3. current build again"
echo "DOWNGRADE-CHECK OK"
