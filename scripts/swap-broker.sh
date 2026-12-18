#!/usr/bin/env bash
# Swap a new agent-msg-bus build into a running broker, on the broker's own host, keeping a way back.
#
#   sudo scripts/swap-broker.sh <new binary> <its sha256>
#
# Each step stops the swap if it fails:
#   1. The new binary's sha256 matches, in its final directory, and it runs. `--version` is also the
#      glibc check: a build linked against a newer glibc than this host's fails here, while the old
#      broker is still serving.
#   2. No rollback name for this version is taken yet: <bin>.pre-<v>, <bin>.failed-<v> and
#      <data>/backup-pre-<v>. A previous attempt left them, and a person should look first.
#   3. The service stops. All three database files (bus.db, bus.db-wal, bus.db-shm) are copied while
#      it is stopped, and each copy's hash is checked. The WAL is not always checkpointed at shutdown,
#      so bus.db alone can be an older but plausible-looking history.
#   4. The installed binary is renamed to <bin>.pre-<v>, the new one takes its place, and the service
#      starts.
#   5. /health must report the new version within AMB_WAIT seconds. "Active" is not enough: a unit
#      can be active while an old process still holds the port, or while the new one has not yet
#      bound it. If the check fails, the old binary goes back and is started again.
#
# The database is NOT restored automatically, because the new build may already have written to it.
# If the old build does not come back either, the script prints the command that restores the copy.
#
# Exit status: 0 swapped and healthy; 1 refused, or aborted or rolled back with the old build healthy
# again; 2 aborted or rolled back but /health does not answer, so a person has to look.
#
# The last line printed is always one machine-readable result, for a wrapper to read:
#   AMB-RESULT status=<swapped|refused|aborted|rolled-back|needs-person> exit=<0|1|2> from=<v> to=<v>
#     rehearsal=<off|passed|failed> asserts=<off|passed|failed> smoke=<off|passed|failed>
#     backup=<path> postswap=<path> reason="<one line>"
# (one line; the values that are not known are empty). Everything above it is for a person.
#
# Optional steps, all OFF unless set (a person running this by hand sees the behaviour of before,
# plus the result line):
#   AMB_REHEARSE=1          after the cold copy, prove the move on a COPY of the database: start the new
#                           build on it (loopback, a free port, --insecure-no-auth), then the OLD build on
#                           the copy the new one has opened, each must report its version on /health and
#                           pass the smoke command. A failure aborts and restarts the old broker, with
#                           the production database untouched. Adds seconds of downtime inside the stop.
#   AMB_ASSERT_UNCHANGED=1  the broker's command line (/proc/<MainPID>/cmdline) and the hash of
#                           `systemctl cat <unit>` must be byte-for-byte the same after the swap as
#                           before it. A difference is a rollback. Unreadable before the stop: refuses.
#   AMB_SMOKE_CMD='...'     a command (run with bash -c) that proves the broker WRITES, which /health
#                           does not. Run with AMB_SMOKE_PHASE (rehearsal-new, rehearsal-old, postswap,
#                           postrollback), AMB_SMOKE_HEALTH (host:port of the broker it should talk
#                           to) and AMB_SMOKE_VERSION set. Exit 0 = pass. Failing in the rehearsal
#                           aborts; after the swap it rolls back; after the rollback it needs a person.
#   AMB_SMOKE_TIMEOUT       seconds for one smoke run, default 60
#   AMB_KEEP=<n>            after a good swap, keep the newest n of <data>/backup-pre-<x.y.z> and
#                           <bin>.pre-<x.y.z> (by version) and remove the rest. Nothing else is ever
#                           removed: not .failed-*, not postswap-*. Default: remove nothing.
#   AMB_ENFORCE_WINDOW=1    refuse, before anything is stopped, unless scripts/run-window.sh swap says the
#                           run window is open (its settings are read from the same environment)
#   AMB_PROC                where /proc is, default /proc (the tests point it at a fake)
#
# When the old build does not come back (exit 2), the database as it stands then is first copied to
# <data>/postswap-<v>, so mail the new build accepted before it failed can be replayed by hand.
#
# Settings, from the environment:
#   AMB_BIN     installed binary              default /usr/local/bin/agent-msg-bus
#   AMB_DATA    the broker's data directory   default /var/lib/agent-msg-bus
#   AMB_UNIT    its systemd unit              default agent-msg-bus.service
#   AMB_HEALTH  host:port to ask for /health  default 127.0.0.1:9450
#   AMB_WAIT    seconds to wait for /health   default 15
#   SYSTEMCTL   the service manager           default systemctl (the tests put a fake here)
#
# Needs bash (for /dev/tcp), sha256sum and timeout. No curl or sqlite3, which a minimal broker host
# often lacks. Tests: scripts/test-swap-broker.sh, run by `cargo test` on Linux.
set -uo pipefail

BIN=${AMB_BIN:-/usr/local/bin/agent-msg-bus}
DATA=${AMB_DATA:-/var/lib/agent-msg-bus}
UNIT=${AMB_UNIT:-agent-msg-bus.service}
HEALTH=${AMB_HEALTH:-127.0.0.1:9450}
WAIT=${AMB_WAIT:-15}
SYSTEMCTL=${SYSTEMCTL:-systemctl}
DBFILES="bus.db bus.db-wal bus.db-shm"

SMOKE_TIMEOUT=${AMB_SMOKE_TIMEOUT:-60}
KEEP=${AMB_KEEP:-0}
PROC=${AMB_PROC:-/proc}

say() { printf '%s\n' "$@"; }

# What the result line says. Set as the steps run.
V="" OLDV="" BACKUP="" POSTSWAP="" REHEARSAL=off ASSERTS=off SMOKE=off
# Every way out goes through here, so the last line is always the result.
finish() { # finish <status> <exit code> [reason]
  local reason
  [ "$ASSERTS" = pending ] && ASSERTS=not-run
  reason=$(printf '%s' "${3:-}" | head -n 1 | tr '"' "'")
  printf 'AMB-RESULT status=%s exit=%s from=%s to=%s rehearsal=%s asserts=%s smoke=%s backup=%s postswap=%s reason="%s"\n' \
    "$1" "$2" "$OLDV" "$V" "$REHEARSAL" "$ASSERTS" "$SMOKE" "$BACKUP" "$POSTSWAP" "$reason"
  exit "$2"
}
sha() { sha256sum "$1" | cut -c1-64; }

# Before the service is touched: undo the staged copy and leave everything else as it was.
refuse() {
  rm -f "$BIN.new"
  say "REFUSED: $1" "Nothing was changed. The running broker was not touched."
  finish refused 1 "$1"
}

# After the stop but before the swap: the old binary is still in place, so start it again, and wait
# until it answers: "aborted" tells the caller that the old broker serves.
abort_and_restart() {
  rm -f "$BIN.new"
  say "ABORTED: $1" "Starting the old build again; the binary was not swapped."
  "$SYSTEMCTL" start "$UNIT"
  LAST_SEEN="no answer"
  if wait_health "$OLDV"; then finish aborted 1 "$1"; fi
  say "NEEDS A PERSON: the old build was started again, but /health on $HEALTH does not answer (last seen: $LAST_SEEN)." \
    "Nothing was swapped and the database was not touched. Its log: journalctl -u $UNIT -n 50"
  finish needs-person 2 "$1; and the old build does not answer /health"
}

# The version /health reports, printed; fails if nothing healthy answers. HTTP/1.0, so the server
# closes the connection after one reply and `cat` ends. $1: host:port, default the broker's.
health_version() {
  local at=${1:-$HEALTH} reply host port
  host=${at%:*} port=${at##*:}
  reply=$(timeout 3 bash -c '
    exec 3<>"/dev/tcp/$1/$2" || exit 1
    printf "GET /health HTTP/1.0\r\nHost: %s\r\n\r\n" "$1" >&3
    cat <&3' _ "$host" "$port" 2>/dev/null) || return 1
  case $reply in *'"ok":true'*) ;; *) return 1 ;; esac
  printf '%s\n' "$reply" | grep -o '"version":"[^"]*"' | head -n 1 | cut -d'"' -f4
}

# Waits for /health to report version $1. An empty $1 accepts any healthy answer, for a build too
# old to report its version. $2: host:port, default the broker's.
LAST_SEEN="no answer"
wait_health() {
  local want=$1 at=${2:-$HEALTH} deadline=$((SECONDS + WAIT)) got
  while [ "$SECONDS" -lt "$deadline" ]; do
    if got=$(health_version "$at"); then
      if [ -z "$want" ] || [ "$got" = "$want" ]; then return 0; fi
      LAST_SEEN="an answer from version ${got:-unknown}"
    fi
    sleep 0.5
  done
  return 1
}

# The caller's smoke command, if any. Passing is the default when there is none.
run_smoke() { # run_smoke <phase> <host:port> <version that should answer>
  [ -n "${AMB_SMOKE_CMD:-}" ] || return 0
  AMB_SMOKE_PHASE=$1 AMB_SMOKE_HEALTH=$2 AMB_SMOKE_VERSION=$3 timeout "$SMOKE_TIMEOUT" bash -c "$AMB_SMOKE_CMD"
}

# A port nothing listens on, never the broker's own.
free_port() {
  local p _
  for _ in $(seq 1 100); do
    p=$((20000 + RANDOM % 40000))
    [ "$p" = "${HEALTH##*:}" ] && continue
    (exec 3<>"/dev/tcp/127.0.0.1/$p") 2> /dev/null || { printf '%s\n' "$p"; return 0; }
  done
  return 1
}

# Start <binary> on the rehearsal copy and check it. Prints why on failure.
rehearse_one() { # rehearse_one <binary> <expected version> <phase> <scratch dir> <port>
  local bin=$1 want=$2 phase=$3 dir=$4 port=$5 pid ok=1 end
  "$bin" serve --listen "127.0.0.1:$port" --db "$dir/bus.db" --insecure-no-auth > "$dir/serve-$phase.log" 2>&1 &
  pid=$!
  if ! wait_health "$want" "127.0.0.1:$port"; then
    say "the $phase build did not report ${want:-a healthy answer} on the copy (last seen: $LAST_SEEN)" "$(tail -n 5 "$dir/serve-$phase.log" 2> /dev/null)"
    ok=0
  elif ! run_smoke "$phase" "127.0.0.1:$port" "$want"; then
    say "the smoke command failed in phase $phase"
    ok=0
  fi
  kill "$pid" 2> /dev/null
  end=$((SECONDS + 10))
  while kill -0 "$pid" 2> /dev/null && [ "$SECONDS" -lt "$end" ]; do sleep 0.2; done
  kill -9 "$pid" 2> /dev/null
  wait "$pid" 2> /dev/null
  [ "$ok" = 1 ]
}

# The service is stopped and the cold copy exists. New build on a copy, then the old build on the copy
# the new one opened. The production database is not read or written.
rehearse() {
  local dir port why=""
  dir=$(mktemp -d "$DATA/.rehearsal-$V.XXXXXX") || { say "cannot make a scratch directory in $DATA"; return 1; }
  port=${AMB_REHEARSE_PORT:-$(free_port)} || { rm -rf "$dir"; say "no free loopback port"; return 1; }
  cp -a "$DATA/backup-pre-$V/." "$dir/" || { rm -rf "$dir"; say "cannot copy the database to $dir"; return 1; }
  say "rehearsing on a copy ($dir, 127.0.0.1:$port)"
  rehearse_one "$BIN.new" "$V" rehearsal-new "$dir" "$port" || why="the new build failed on a copy of the database"
  if [ -z "$why" ]; then
    rehearse_one "$BIN" "$OLDV" rehearsal-old "$dir" "$port" || why="the old build cannot open the database the new build migrated (the rollback would not work)"
  fi
  rm -rf "$dir"
  [ -z "$why" ] && return 0
  say "$why"
  return 1
}

# What a swap must not change: the hash of the running command line, and of the unit's text.
snapshot() { # prints "<cmdline hash> <unit hash>"; fails if either cannot be read
  local pid ch uh unit
  pid=$("$SYSTEMCTL" show -p MainPID --value "$UNIT" 2> /dev/null) || return 1
  [[ $pid =~ ^[1-9][0-9]*$ ]] || return 1
  [ -r "$PROC/$pid/cmdline" ] || return 1
  ch=$(sha256sum < "$PROC/$pid/cmdline" | cut -c1-64)
  unit=$("$SYSTEMCTL" cat "$UNIT" 2> /dev/null) || return 1
  uh=$(printf '%s' "$unit" | sha256sum | cut -c1-64)
  printf '%s %s\n' "$ch" "$uh"
}

# Version of a path name like backup-pre-0.5.1, empty unless it is exactly x.y.z.
only_versions() { grep -E '^[0-9]+\.[0-9]+\.[0-9]+$' || true; }

# Keep the newest $KEEP of each kind, by version; never the swap that just happened.
retain() {
  local kind prefix list v n
  [ "$KEEP" -gt 0 ] 2> /dev/null || return 0
  for kind in "$DATA/backup-pre-" "$BIN.pre-"; do
    prefix=$kind
    list=$(for p in "$prefix"*; do [ -e "$p" ] && printf '%s\n' "${p#"$prefix"}"; done | only_versions | sort -V -r)
    n=0
    while IFS= read -r v; do
      [ -n "$v" ] || continue
      n=$((n + 1))
      [ "$n" -le "$KEEP" ] && continue
      [ "$v" = "$V" ] && continue
      rm -rf "${prefix}${v}" && say "removed ${prefix}${v}"
    done <<< "$list"
  done
}

# After the new build answers: what must not have changed, and the caller's write check. Sets BAD.
check_after_swap() {
  if [ "$ASSERTS" = pending ]; then
    AFTER=$(snapshot) || AFTER=unreadable
    if [ "$AFTER" = "$BEFORE" ]; then ASSERTS=passed; else ASSERTS=failed; fi
  fi
  if [ "$ASSERTS" = failed ] && [ "${AFTER%% *}" != "${BEFORE%% *}" ]; then
    BAD="the broker's command line is not what it was before the swap (a flag was added, removed or changed)"
  elif [ "$ASSERTS" = failed ]; then
    BAD="the unit text (systemctl cat $UNIT) is not what it was before the swap"
  fi
  [ -z "$BAD" ] && [ -n "${AMB_SMOKE_CMD:-}" ] || return 0
  if run_smoke postswap "$HEALTH" "$V"; then SMOKE=passed; else SMOKE=failed; BAD="the smoke command failed after the swap"; fi
}

[ $# -eq 2 ] || { say "usage: $0 <new binary> <its sha256>" "Settings and steps: the comment at the top of this file."; exit 1; }
NEW=$1
EXPECT=$2

[[ $KEEP =~ ^[0-9]+$ ]] || refuse "AMB_KEEP is '$KEEP', not a number"
[ -f "$NEW" ] || refuse "no file at $NEW"
[ -x "$BIN" ] || refuse "no installed binary at $BIN. This script replaces one; it does not install the first. Set AMB_BIN if it lives elsewhere."
[ "$(readlink -f "$NEW")" != "$(readlink -f "$BIN")" ] || refuse "$NEW is the installed binary itself"
[ -e "$DATA/bus.db" ] || refuse "no bus.db in $DATA. Set AMB_DATA to the broker's data directory."

# 1. Integrity and "does it run here", checked in the directory it will run from.
got=$(sha "$NEW")
[ "$got" = "$EXPECT" ] || refuse "sha256 of $NEW is $got, expected $EXPECT"
cp "$NEW" "$BIN.new" && chmod 0755 "$BIN.new" || refuse "cannot stage the new binary at $BIN.new"
got=$(sha "$BIN.new")
[ "$got" = "$EXPECT" ] || refuse "the staged copy $BIN.new has sha256 $got, expected $EXPECT"
out=$("$BIN.new" --version 2>&1) || refuse "the new binary does not run on this host: $out
A 'GLIBC_x.y not found' here means it was built against a newer glibc than this host has (docs/operations.md, section 1)."
V=$(printf '%s\n' "$out" | awk 'NR == 1 { print $2 }')
[[ $V =~ ^[0-9]+\.[0-9]+\.[0-9]+ ]] || refuse "cannot read a version from: $out"
OLDV=$("$BIN" --version 2>/dev/null | awk 'NR == 1 { print $2 }')

# 2. Rollback names.
for p in "$BIN.pre-$V" "$BIN.failed-$V" "$DATA/backup-pre-$V" "$DATA/postswap-$V"; do
  [ -e "$p" ] && refuse "$p already exists. An earlier swap to $V left it. Check it, then move it aside."
done
say "installed: ${OLDV:-unknown}   new: $V   sha256 ok, runs here"
if [ "${AMB_ENFORCE_WINDOW:-0}" = 1 ]; then
  win=$("$(dirname "$0")/run-window.sh" swap 2>&1) || refuse "$win"
fi
if [ "${AMB_ASSERT_UNCHANGED:-0}" = 1 ]; then
  BEFORE=$(snapshot) || refuse "cannot read the running command line or the unit text (MainPID, $PROC/<pid>/cmdline, systemctl cat), so the swap could not be checked against them"
  say "recorded the running command line and the unit text"
  ASSERTS=pending
fi

# 3. Stop, then a cold copy of all three database files.
"$SYSTEMCTL" stop "$UNIT"
if "$SYSTEMCTL" is-active --quiet "$UNIT"; then
  rm -f "$BIN.new"
  say "ABORTED: $UNIT is still active after stop. Nothing was swapped."
  finish aborted 1 "$UNIT is still active after stop"
fi
say "stopped $UNIT"
mkdir "$DATA/backup-pre-$V" || abort_and_restart "cannot create $DATA/backup-pre-$V"
for f in $DBFILES; do
  [ -e "$DATA/$f" ] || continue
  cp -a "$DATA/$f" "$DATA/backup-pre-$V/$f" || abort_and_restart "cannot copy $f"
  [ "$(sha "$DATA/$f")" = "$(sha "$DATA/backup-pre-$V/$f")" ] || abort_and_restart "the copy of $f does not match the original"
done
BACKUP="$DATA/backup-pre-$V"
say "database copied to $DATA/backup-pre-$V: $(cd "$DATA/backup-pre-$V" && echo *)"

if [ "${AMB_REHEARSE:-0}" = 1 ]; then
  if rehearse; then REHEARSAL=passed; say "rehearsal passed"
  else REHEARSAL=failed; abort_and_restart "the rehearsal on a copy failed; the production database was not touched"; fi
fi

# 4. Swap and start.
mv "$BIN" "$BIN.pre-$V" || abort_and_restart "cannot rename $BIN"
if ! mv "$BIN.new" "$BIN"; then
  mv "$BIN.pre-$V" "$BIN"
  abort_and_restart "cannot move the new binary into place"
fi
"$SYSTEMCTL" start "$UNIT"

# 5. The new build has to say so itself, and leave what must not change as it was.
BAD=""
if wait_health "$V"; then
  check_after_swap
  if [ -z "$BAD" ]; then
    say "SWAPPED: /health on $HEALTH reports $V." \
      "Rollback binary: $BIN.pre-$V   database copy: $DATA/backup-pre-$V"
    retain
    finish swapped 0
  fi
  say "$V answers on /health, but $BAD." "Rolling back to ${OLDV:-the previous build}."
  WHY="$BAD"
else
  say "The new build did not report $V on /health within ${WAIT}s (last seen: $LAST_SEEN)." \
    "Rolling back to ${OLDV:-the previous build}."
  WHY="the new build did not report $V on /health within ${WAIT}s"
fi
"$SYSTEMCTL" stop "$UNIT"
mv "$BIN" "$BIN.failed-$V" && mv "$BIN.pre-$V" "$BIN"
# A unit with Restart= may have hit its start limit while the new build crashed in a loop. It then
# refuses this start ("start request repeated too quickly") until the counter is cleared.
"$SYSTEMCTL" reset-failed "$UNIT" 2> /dev/null || true
"$SYSTEMCTL" start "$UNIT"
LAST_SEEN="no answer"
if wait_health "$OLDV"; then
  if [ -n "${AMB_SMOKE_CMD:-}" ] && ! run_smoke postrollback "$HEALTH" "$OLDV"; then
    SMOKE=failed
    NEEDS="the previous build is back and answers /health, but the smoke command fails on it (it may not be able to write)"
  else
    say "ROLLED BACK: /health on $HEALTH reports ${OLDV:-a healthy broker} again." \
      "The failed build is kept as $BIN.failed-$V. Its log: journalctl -u $UNIT -n 50"
    finish rolled-back 1 "$WHY"
  fi
else
  NEEDS="the previous build is back in place, but /health does not answer (last seen: $LAST_SEEN)"
fi

# Exit 2. First keep what the database holds now: the new build may have accepted mail before it
# failed, and the restore command below overwrites it.
"$SYSTEMCTL" stop "$UNIT" 2> /dev/null || true
if mkdir "$DATA/postswap-$V" 2> /dev/null; then
  for f in $DBFILES; do
    [ -e "$DATA/$f" ] && cp -a "$DATA/$f" "$DATA/postswap-$V/$f"
  done
  POSTSWAP="$DATA/postswap-$V"
  say "The database as it stands now is kept in $POSTSWAP, so mail accepted since the swap can be replayed by hand."
fi
say "NEEDS A PERSON: $NEEDS." \
  "The new build may have changed the database before it failed. To restore the copy taken before the swap:" \
  "  $SYSTEMCTL stop $UNIT && rm -f $DATA/bus.db-wal $DATA/bus.db-shm && cp -a $DATA/backup-pre-$V/. $DATA/ && $SYSTEMCTL start $UNIT" \
  "The rm matters: a WAL left beside the restored bus.db would be replayed into it."
finish needs-person 2 "$NEEDS"
