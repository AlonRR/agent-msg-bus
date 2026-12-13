#!/usr/bin/env bash
# Tests for check-release.sh. `cargo test` runs this on Linux (tests/release_scripts.rs); it also
# runs on its own: `bash scripts/test-check-release.sh`.
#
# Each case builds a throwaway git repository with signed, unsigned and odd tags. The signing key
# is made here, at run time, in a temp directory (ssh-keygen, no passphrase) and never kept.
# Needs git with ssh signing, and ssh-keygen.
set -uo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
CHECK="$HERE/check-release.sh"
command -v ssh-keygen > /dev/null || { echo "test-check-release: needs ssh-keygen"; exit 1; }

PASS=0
FAIL=0
check() { if "${@:2}"; then PASS=$((PASS + 1)); else FAIL=$((FAIL + 1)); echo "  FAIL: $1"; fi; }
is() { [ "$1" = "$2" ]; }
has() { case $1 in *"$2"*) return 0 ;; esac; return 1; }

W=$(mktemp -d)
trap 'rm -rf "$W"' EXIT
ssh-keygen -q -t ed25519 -N '' -C owner -f "$W/owner" > /dev/null
ssh-keygen -q -t ed25519 -N '' -C stranger -f "$W/stranger" > /dev/null
printf 'owner@example.test namespaces="git" %s\n' "$(cut -d' ' -f1,2 "$W/owner.pub")" > "$W/allowed"

export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_SYSTEM=/dev/null
export GIT_AUTHOR_NAME=Owner GIT_AUTHOR_EMAIL=owner@example.test GIT_COMMITTER_NAME=Owner GIT_COMMITTER_EMAIL=owner@example.test
NOW=2000000000                       # "now" for every verdict; tags are dated relative to it
HOUR=3600

new_repo() { # new_repo: R = a repo on main with Cargo.toml version 0.5.1
  R=$(mktemp -d -p "$W")
  git -C "$R" init -q -b main
  printf '[package]\nname = "x"\nversion = "0.5.1"\n' > "$R/Cargo.toml"
  git -C "$R" add Cargo.toml && git -C "$R" commit -q -m base
}
bump() { # bump <version>: a commit on the current branch that sets Cargo.toml's version
  printf '[package]\nname = "x"\nversion = "%s"\n' "$1" > "$R/Cargo.toml"
  git -C "$R" commit -q -am "release $1"
}
# tag <name> <hours before NOW> <signing key | none | light> [message]
tag() {
  local name=$1 ago=$2 key=$3 msg=${4:-release} when
  when=$((NOW - ago * HOUR))
  case $key in
    light) git -C "$R" tag "$name" ;;
    none) GIT_COMMITTER_DATE="@$when +0000" git -C "$R" tag -a -m "$msg" "$name" ;;
    *) GIT_COMMITTER_DATE="@$when +0000" git -C "$R" -c gpg.format=ssh -c user.signingkey="$key.pub" tag -s -m "$msg" "$name" ;;
  esac
}
verdict() { # verdict <tag> <installed> [extra flags]; sets OUT and RC
  local t=$1 inst=$2
  shift 2
  OUT=$("$CHECK" "$R" "$t" "$W/allowed" "$inst" --main-ref main --now "$NOW" "$@" 2>&1)
  RC=$?
}
expect() { # expect <verdict word> <exit code> <reason fragment>
  check "$1/$2: $OUT" is "$RC" "$2"
  check "verdict $1" has "$OUT" "VERDICT $1 "
  check "reason has '$3'" has "$OUT" "$3"
}

echo "a signed patch on main, old enough"
new_repo; bump 0.5.2; tag v0.5.2 30 "$W/owner"
verdict v0.5.2 0.5.1 --first-seen $((NOW - 30 * HOUR))
expect eligible 0 "class=patch"
check "names the tag object" has "$OUT" "tag_oid=$(git -C "$R" rev-parse v0.5.2)"

echo "a patch inside its 24 hour soak waits, quietly"
new_repo; bump 0.5.2; tag v0.5.2 2 "$W/owner"
verdict v0.5.2 0.5.1 --first-seen $((NOW - 2 * HOUR))
expect wait 10 "soak"

echo "the soak counts from the later of the tag date and first sight"
new_repo; bump 0.5.2; tag v0.5.2 100 "$W/owner"
verdict v0.5.2 0.5.1 --first-seen $((NOW - HOUR))
expect wait 10 "soak"
verdict v0.5.2 0.5.1
expect wait 10 "first seen"

echo "an unsigned annotated tag is an alarm"
new_repo; bump 0.5.2; tag v0.5.2 30 none
verdict v0.5.2 0.5.1 --first-seen 0
expect alarm 20 "signature"

echo "a tag signed by someone else is an alarm"
new_repo; bump 0.5.2; tag v0.5.2 30 "$W/stranger"
verdict v0.5.2 0.5.1 --first-seen 0
expect alarm 20 "signature"

echo "a lightweight tag is an alarm"
new_repo; bump 0.5.2; tag v0.5.2 30 light
verdict v0.5.2 0.5.1 --first-seen 0
expect alarm 20 "not an annotated tag"

echo "a signed tag on a commit that is not on main is an alarm"
new_repo; git -C "$R" checkout -q -b side; bump 0.5.2; tag v0.5.2 30 "$W/owner"; git -C "$R" checkout -q main
verdict v0.5.2 0.5.1 --first-seen 0
expect alarm 20 "not on main"

echo "a tag that moved since it was first seen is an alarm"
new_repo; bump 0.5.2; tag v0.5.2 30 "$W/owner"
verdict v0.5.2 0.5.1 --first-seen 0 --recorded-oid 0123456789abcdef0123456789abcdef01234567
expect alarm 20 "moved"
verdict v0.5.2 0.5.1 --first-seen 0 --recorded-oid "$(git -C "$R" rev-parse v0.5.2)"
expect eligible 0 "class=patch"

echo "Cargo.toml that does not match the tag is an alarm"
new_repo; tag v0.5.2 30 "$W/owner"
verdict v0.5.2 0.5.1 --first-seen 0
expect alarm 20 "Cargo.toml"

echo "an older or equal version is skipped, never a downgrade"
new_repo; bump 0.5.2; tag v0.5.2 30 "$W/owner"
verdict v0.5.2 0.5.3 --first-seen 0
expect skip 11 "not newer"
verdict v0.5.2 0.5.2 --first-seen 0
expect skip 11 "not newer"

echo "a pre-release or a name that is not vX.Y.Z is skipped"
new_repo; bump 0.5.2; tag v0.5.2-rc1 30 "$W/owner"
verdict v0.5.2-rc1 0.5.1 --first-seen 0
expect skip 11 "pre-release"

echo "a minor without the directive waits for the owner, even after 72 hours"
new_repo; bump 0.6.0; tag v0.6.0 200 "$W/owner" "release 0.6.0"
verdict v0.6.0 0.5.1 --first-seen 0
expect needs-owner 12 "Broker-update: auto"
check "says minor" has "$OUT" "class=minor"

echo "a minor with the directive is eligible after 72 hours, and waits before"
new_repo; bump 0.6.0; tag v0.6.0 100 "$W/owner" "$(printf 'release 0.6.0\n\nBroker-update: auto')"
verdict v0.6.0 0.5.1 --first-seen 0
expect eligible 0 "class=minor"
new_repo; bump 0.6.0; tag v0.6.0 48 "$W/owner" "$(printf 'release 0.6.0\n\nBroker-update: auto')"
verdict v0.6.0 0.5.1 --first-seen 0
expect wait 10 "soak"

echo "the directive 'manual', or one that is not an exact line, is not auto"
new_repo; bump 0.6.0; tag v0.6.0 100 "$W/owner" "$(printf 'release 0.6.0\n\nBroker-update: manual')"
verdict v0.6.0 0.5.1 --first-seen 0
expect needs-owner 12 "Broker-update: auto"
new_repo; bump 0.6.0; tag v0.6.0 100 "$W/owner" "$(printf 'release 0.6.0\n\nnot Broker-update: auto really')"
verdict v0.6.0 0.5.1 --first-seen 0
expect needs-owner 12 "Broker-update: auto"

echo "a patch ignores the directive's absence"
new_repo; bump 0.5.2; tag v0.5.2 30 "$W/owner" "plain"
verdict v0.5.2 0.5.1 --first-seen 0
expect eligible 0 "class=patch"

echo "hold, failed, and pin"
new_repo; bump 0.5.2; tag v0.5.2 30 "$W/owner"
verdict v0.5.2 0.5.1 --first-seen 0 --hold
expect skip 11 "hold"
verdict v0.5.2 0.5.1 --first-seen 0 --failed "v0.5.0 v0.5.2"
expect skip 11 "failed"
verdict v0.5.2 0.5.1 --first-seen 0 --failed "v0.5.20"
expect eligible 0 "class=patch"
verdict v0.5.2 0.5.1 --first-seen 0 --pin 0.5.1
expect skip 11 "pin"
verdict v0.5.2 0.5.1 --first-seen 0 --pin 0.5.2
expect eligible 0 "class=patch"
verdict v0.5.2 0.5.1 --first-seen 0 --pin ""
expect eligible 0 "class=patch"
new_repo; bump 0.6.0; tag v0.6.0 200 "$W/owner" "$(printf 'x\n\nBroker-update: auto')"
verdict v0.6.0 0.5.1 --first-seen 0 --pin 0.5.9
expect skip 11 "pin"

echo "usage errors are exit 64 and say so"
OUT=$("$CHECK" 2>&1); RC=$?
check "no arguments: exit 64 ($OUT)" is "$RC" 64
new_repo
verdict v9.9.9 0.5.1 --first-seen 0
check "a tag that does not exist is an alarm-free skip, exit 11 ($OUT)" is "$RC" 11
check "says no such tag" has "$OUT" "no such tag"

echo
echo "$((PASS + FAIL)) checks, $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ] && [ "$PASS" -gt 0 ]
