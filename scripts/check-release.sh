#!/usr/bin/env bash
# Is this tag a release the broker may be updated to? A verdict and a reason, nothing else: it
# changes nothing in the repository and nothing on any host.
#
#   scripts/check-release.sh <repo> <tag> <allowed-signers> <installed-version> [options]
#
#   <repo>              a git repository (a clone) that has the tag and the main branch
#   <allowed-signers>   an ssh allowed-signers file holding only the owner's key
#   <installed-version> what the running broker's /health reports, e.g. 0.5.1
#
# Options (the caller keeps the state, this script only reads what it is handed):
#   --main-ref <ref>        the branch a release must be on, default origin/main
#   --now <epoch>           the clock, default now
#   --first-seen <epoch>    when the caller first saw this tag. The soak counts from the later of this
#                           and the signed tagger date; absent, it counts from now (so: wait)
#   --recorded-oid <oid>    the tag object id recorded on first sight; a different one is an alarm
#   --failed "<tags>"       versions that failed before, space separated (v0.5.2 v0.5.3)
#   --pin <version>         never go above it. `--pin ""` (given but empty) means patches only
#                           within the installed minor, unless the signed tag says Broker-update: auto
#   --hold                  the hold file exists: do nothing
#   --patch-soak-hours <n>  default 24
#   --minor-soak-hours <n>  default 72
#
# Checks, in this order (the first that fails decides):
#   hold; the name is vX.Y.Z with no pre-release suffix; strictly newer than installed; not failed;
#   not above the pin; the tag is annotated (a tag object); its SSH signature verifies against the
#   allowed signers; its commit is an ancestor of the main ref; Cargo.toml at the tag says the tag's
#   version; the tag object is the recorded one; a minor needs the line `Broker-update: auto` in the
#   signed message; the soak has passed (24 h patch, 72 h minor).
#
# Output: one line,  VERDICT <word> <reason> [class=patch|minor tag_oid=<oid> tagged=<epoch> ...]
# Exit status:
#   0  eligible        every check passed
#   10 wait            all passed but the soak; stay quiet and ask again later
#   11 skip            nothing to do (hold, pre-release, not newer, failed, above the pin, no such tag)
#   12 needs-owner     a minor that is not marked `Broker-update: auto`: tell the owner, do not update
#   20 alarm           the tag is not trustworthy (unsigned, lightweight, wrong key, off main, moved,
#                      Cargo.toml disagrees): tell the owner
#   64 usage
# Needs git (with ssh signing, so ssh-keygen) and bash.
set -uo pipefail

usage() { echo "usage: $0 <repo> <tag> <allowed-signers> <installed-version> [--main-ref R] [--now N] [--first-seen N] [--recorded-oid O] [--failed 'v1 v2'] [--pin V] [--hold] [--patch-soak-hours N] [--minor-soak-hours N]" >&2; exit 64; }
[ $# -ge 4 ] || usage
REPO=$1 TAG=$2 SIGNERS=$3 INSTALLED=${4#v}
shift 4
MAIN=origin/main NOW=$(date +%s) FIRST="" RECORDED="" FAILED="" PIN="" HAVE_PIN=0 HOLD=0 PATCH_H=24 MINOR_H=72
while [ $# -gt 0 ]; do
  case $1 in
    --main-ref) MAIN=${2:?}; shift 2 ;;
    --now) NOW=${2:?}; shift 2 ;;
    --first-seen) FIRST=${2:?}; shift 2 ;;
    --recorded-oid) RECORDED=${2:?}; shift 2 ;;
    --failed) FAILED=${2-}; shift 2 ;;
    --pin) PIN=${2-}; HAVE_PIN=1; shift 2 ;;
    --hold) HOLD=1; shift ;;
    --patch-soak-hours) PATCH_H=${2:?}; shift 2 ;;
    --minor-soak-hours) MINOR_H=${2:?}; shift 2 ;;
    *) usage ;;
  esac
done

CODE=0
verdict() { # verdict <word> <exit> <reason> [extra]
  printf 'VERDICT %s %s%s\n' "$1" "$3" "${4:+ $4}"
  exit "$2"
}
git_() { git -C "$REPO" "$@"; }
newer() { # newer <a> <b>: a is strictly greater than b
  [ "$1" != "$2" ] && [ "$(printf '%s\n%s\n' "$1" "$2" | sort -V | tail -n 1)" = "$1" ]
}

[ "$HOLD" = 0 ] || verdict skip 11 "hold is set"
[[ $TAG =~ ^v([0-9]+)\.([0-9]+)\.([0-9]+)$ ]] || verdict skip 11 "$TAG is not a plain vX.Y.Z release (pre-release or other name)"
VER=${TAG#v}
CMAJ=${BASH_REMATCH[1]} CMIN=${BASH_REMATCH[2]}
[[ $INSTALLED =~ ^([0-9]+)\.([0-9]+)\.[0-9]+ ]] || verdict skip 11 "installed version '$INSTALLED' is not readable"
IMAJ=${BASH_REMATCH[1]} IMIN=${BASH_REMATCH[2]}
newer "$VER" "$INSTALLED" || verdict skip 11 "$VER is not newer than the installed $INSTALLED"
for f in $FAILED; do [ "$f" = "$TAG" ] && verdict skip 11 "$TAG failed before and was not cleared"; done
if [ "$HAVE_PIN" = 1 ] && [ -n "$PIN" ] && newer "$VER" "${PIN#v}"; then verdict skip 11 "$VER is above the pin ${PIN#v}"; fi

git_ rev-parse -q --verify "refs/tags/$TAG" > /dev/null || verdict skip 11 "no such tag $TAG in the repository"
[ "$(git_ cat-file -t "refs/tags/$TAG")" = tag ] || verdict alarm 20 "$TAG is not an annotated tag (a lightweight tag carries no signature)"
OID=$(git_ rev-parse "refs/tags/$TAG")
sig=$(git_ -c gpg.format=ssh -c gpg.ssh.allowedSignersFile="$SIGNERS" tag -v "$TAG" 2>&1) \
  || verdict alarm 20 "the signature of $TAG does not verify against the allowed signers ($(printf '%s' "$sig" | tail -n 1))"
COMMIT=$(git_ rev-parse "refs/tags/$TAG^{commit}")
git_ merge-base --is-ancestor "$COMMIT" "$MAIN" 2> /dev/null || verdict alarm 20 "the commit of $TAG is not on main ($MAIN)"
CARGO=$(git_ show "$COMMIT:Cargo.toml" 2> /dev/null | sed -n 's/^version *= *"\(.*\)"/\1/p' | head -n 1)
[ "$CARGO" = "$VER" ] || verdict alarm 20 "Cargo.toml at $TAG says version '${CARGO:-none}', not $VER"
if [ -n "$RECORDED" ] && [ "$RECORDED" != "$OID" ]; then
  verdict alarm 20 "$TAG moved: it was $RECORDED when first seen, it is $OID now"
fi

CLASS=patch
{ [ "$CMAJ" != "$IMAJ" ] || [ "$CMIN" != "$IMIN" ]; } && CLASS=minor
TAGGED=$(git_ for-each-ref "refs/tags/$TAG" --format='%(taggerdate:unix)')
INFO="class=$CLASS tag_oid=$OID tagged=$TAGGED"

if [ "$CLASS" = minor ]; then
  # Only the signed part of the message counts: everything before the signature block.
  MSG=$(git_ cat-file tag "$TAG" | sed '1,/^$/d' | sed '/^-----BEGIN SSH SIGNATURE-----/,$d')
  printf '%s\n' "$MSG" | grep -qx 'Broker-update: auto' \
    || verdict needs-owner 12 "$VER is a minor release and its signed tag message has no 'Broker-update: auto' line, so it waits for the owner" "$INFO"
fi

SINCE=$TAGGED
[ -n "$FIRST" ] && [ "$FIRST" -gt "$SINCE" ] && SINCE=$FIRST
[ -n "$FIRST" ] || SINCE=$NOW
HOURS=$PATCH_H
[ "$CLASS" = minor ] && HOURS=$MINOR_H
ELIGIBLE_AT=$((SINCE + HOURS * 3600))
if [ "$NOW" -lt "$ELIGIBLE_AT" ]; then
  why="soak not met: a $CLASS needs ${HOURS} h from the later of the tag date and first seen"
  [ -n "$FIRST" ] || why="$why (first seen: now)"
  verdict wait 10 "$why" "$INFO eligible_at=$ELIGIBLE_AT"
fi
verdict eligible 0 "$TAG passed every check ($CLASS, soak ${HOURS} h)" "$INFO"
