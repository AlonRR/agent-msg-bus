#!/usr/bin/env bash
# Tests for run-window.sh and for swap-broker.sh's AMB_ENFORCE_WINDOW. Run by `cargo test` on Linux
# (tests/release_scripts.rs), or on its own: `bash scripts/test-run-window.sh`.
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
W="$HERE/run-window.sh"
PASS=0
FAIL=0
check() { if "${@:2}"; then PASS=$((PASS + 1)); else FAIL=$((FAIL + 1)); echo "  FAIL: $1"; fi; }
is() { [ "$1" = "$2" ]; }
has() { case $1 in *"$2"*) return 0 ;; esac; return 1; }
# at <what> <"YYYY-MM-DD HH:MM"> <expected exit> [reason fragment]; the env of the caller applies
at() {
  local mode=$1 when=$2 want=$3 frag=${4:-}
  OUT=$(AMB_WINDOW_NOW="$when" "$W" "$mode" 2>&1); RC=$?
  check "$mode at $when: exit $want, got $RC ($OUT)" is "$RC" "$want"
  [ -z "$frag" ] || check "'$frag' in: $OUT" has "$OUT" "$frag"
}
# 2026-12-13 is a Sunday (ISO 7); 2026-12-14 Monday (1)

echo "the defaults: every day, start 09:00-20:00, swap not after 21:00"
at start "2026-12-13 09:00" 0 "WINDOW ok"
at start "2026-12-13 20:00" 0
at start "2026-12-13 08:59" 1 "before 09:00"
at start "2026-12-13 20:01" 1 "after 20:00"
at start "2026-12-13 22:30" 1 "WINDOW closed"
at start "2026-12-13 03:00" 1
at swap "2026-12-13 20:59" 0
at swap "2026-12-13 21:00" 0
at swap "2026-12-13 21:01" 1 "after 21:00"
at swap "2026-12-13 08:00" 1 "before 09:00"
at start "2026-12-14 12:00" 0
at start "2026-12-19 12:00" 0

echo "everything can be changed"
export AMB_WINDOW_START_NOT_BEFORE=10:30 AMB_WINDOW_START_NOT_AFTER=17:00 AMB_WINDOW_SWAP_NOT_AFTER=20:30
at start "2026-12-13 10:29" 1
at start "2026-12-13 10:30" 0
at start "2026-12-13 17:01" 1
at swap "2026-12-13 20:30" 0
at swap "2026-12-13 20:31" 1
export AMB_WINDOW_DAYS="7 1 2 3 4"
at start "2026-12-13 12:00" 0       # Sunday
at start "2026-12-14 12:00" 0       # Monday
at start "2026-12-18 12:00" 1 "weekday"   # Friday
at swap "2026-12-19 12:00" 1 "weekday"    # Saturday
unset AMB_WINDOW_START_NOT_BEFORE AMB_WINDOW_START_NOT_AFTER AMB_WINDOW_SWAP_NOT_AFTER AMB_WINDOW_DAYS

echo "bad settings and usage are refused, not guessed"
OUT=$(AMB_WINDOW_START_NOT_AFTER=25:00 AMB_WINDOW_NOW="2026-12-13 12:00" "$W" start 2>&1); RC=$?
check "a time that is not HH:MM: exit 64 ($OUT)" is "$RC" 64
OUT=$(AMB_WINDOW_DAYS="8" AMB_WINDOW_NOW="2026-12-13 12:00" "$W" start 2>&1); RC=$?
check "a weekday outside 1-7: exit 64 ($OUT)" is "$RC" 64
OUT=$("$W" sometimes 2>&1); RC=$?
check "an unknown mode: exit 64" is "$RC" 64

echo
echo "$((PASS + FAIL)) checks, $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ] && [ "$PASS" -gt 0 ]
