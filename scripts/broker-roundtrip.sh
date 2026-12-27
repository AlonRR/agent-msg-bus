#!/usr/bin/env bash
# Does the broker WRITE? /health answers while a broker that cannot write (a read-only data
# directory) is still "healthy", so this sends a real message through the client CLI and reads it back.
#
#   scripts/broker-roundtrip.sh <machine>
#
# Registers <machine>/amb-selftest-a and <machine>/amb-selftest-b, sends a message with a fresh body from
# a to b (two addresses, so a broker without self-delivery passes too), reads it back on b,
# checks the body and sender, acks it, checks nothing is left unread, and forgets both addresses, on
# success and on failure alike. The addresses are plain `<repo>` shapes, never session addresses.
#
# <machine> must be one the token acts for (a token acts only for its own machine's addresses).
#
# Settings, from the environment:
#   AMB_CLI    the client binary                 default agent-msg-bus
#   AMB_URL    the broker's base URL             default http://$AMB_SMOKE_HEALTH if that is set (the
#              swap script's smoke hook sets it), else the client's own default
#   AMB_TOKEN  the token, read by the client itself (never printed here)
#   AMB_CA_FILE as the client
#   AMB_RT_TIMEOUT  seconds for each client call, default 20
#
# Output: one line.  ROUNDTRIP ok sent=<id>   or   ROUNDTRIP fail step=<step> reason="<why>"
# Exit status: 0 the round trip passed; 1 it did not; 64 usage.
# Run it twice with different AMB_URL for a broker with a second route (a TLS front).
# Needs bash, timeout and the client; no curl, jq or python. Tests: scripts/test-broker-roundtrip.sh.
set -uo pipefail

[ $# -eq 1 ] && [ -n "$1" ] || { echo "usage: $0 <machine>" >&2; exit 64; }
MACHINE=$1
CLI=${AMB_CLI:-agent-msg-bus}
TMO=${AMB_RT_TIMEOUT:-20}
[ -n "${AMB_URL:-}" ] || { [ -z "${AMB_SMOKE_HEALTH:-}" ] || export AMB_URL="http://$AMB_SMOKE_HEALTH"; }
A="$MACHINE/amb-selftest-a" B="$MACHINE/amb-selftest-b"
NONCE="roundtrip-$(date +%s)-$RANDOM$RANDOM"

# A send the broker does not take must fail the round trip, not be saved in this machine's outbox.
# The environment, not the flag: an older client ignores it and would reject `--no-hold`.
export AMB_NO_HOLD=1

cli() { timeout "$TMO" "$CLI" "$@" 2>&1; }
cleanup() { cli forget "$A" > /dev/null; cli forget "$B" > /dev/null; }
fail() { # fail <step> <reason>
  local why
  why=$(printf '%s' "$2" | tr '\n"' " '" | cut -c1-300)
  cleanup
  printf 'ROUNDTRIP fail step=%s reason="%s"\n' "$1" "$why"
  exit 1
}

out=$(cli register "$A" --machine "$MACHINE") || fail register "$out"
out=$(cli register "$B" --machine "$MACHINE") || fail register "$out"
out=$(cli send --from "$A" --to "$B" --subject roundtrip --body "$NONCE") || fail send "$out"
read_json=$(cli read "$B" --unread --json) || fail read "$read_json"
case $read_json in *"\"body\":\"$NONCE\""*) ;; *) fail read "the message was not there, or had another body: $read_json" ;; esac
case $read_json in *"\"from\":\"$A\""*) ;; *) fail read "the message did not come from $A: $read_json" ;; esac
id=$(printf '%s' "$read_json" | grep -o '"id":"[^"]*"' | head -n 1 | cut -d'"' -f4)
[ -n "$id" ] || fail read "no message id in: $read_json"
out=$(cli ack "$B" "$id") || fail ack "$out"
left=$(cli read "$B" --unread --json) || fail ack "$left"
case $left in *'"total":0'*) ;; *) fail ack "still unread after the ack: $left" ;; esac
cleanup
printf 'ROUNDTRIP ok sent=%s\n' "$id"
