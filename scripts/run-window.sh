#!/usr/bin/env bash
# May an unattended broker update start (or swap) now? Reads the clock and the settings, says yes or no.
#
#   scripts/run-window.sh start     the run may begin
#   scripts/run-window.sh swap      the service may be stopped for the swap (the last point of no return
#                                   before the rollback, which must also finish inside the window)
#
# Settings, from the environment (HH:MM, 24 hour, in the zone below):
#   AMB_WINDOW_START_NOT_BEFORE  default 09:00
#   AMB_WINDOW_START_NOT_AFTER   default 20:00
#   AMB_WINDOW_SWAP_NOT_AFTER    default 21:00   (a failed swap rolls back, which takes minutes: leave
#                                                 room for it before the hour the host may not be used)
#   AMB_WINDOW_DAYS              default "1 2 3 4 5 6 7"   ISO weekdays, Monday is 1, Sunday is 7
#   AMB_WINDOW_TZ                default: the host's own zone. Name a zone (Area/City), never an offset.
#   AMB_WINDOW_NOW               "YYYY-MM-DD HH:MM" instead of the clock, for tests
# `swap` also refuses before AMB_WINDOW_START_NOT_BEFORE: a run that waited overnight must not swap at 03:00.
#
# Output: one line, `WINDOW ok` or `WINDOW closed <why>`. Exit 0 open, 1 closed, 64 usage or a bad setting.
set -uo pipefail
MODE=${1:-}
case $MODE in start | swap) ;; *) echo "usage: $0 start|swap" >&2; exit 64 ;; esac
FROM=${AMB_WINDOW_START_NOT_BEFORE:-09:00}
LAST_START=${AMB_WINDOW_START_NOT_AFTER:-20:00}
LAST_SWAP=${AMB_WINDOW_SWAP_NOT_AFTER:-21:00}
DAYS=${AMB_WINDOW_DAYS:-1 2 3 4 5 6 7}
for t in "$FROM" "$LAST_START" "$LAST_SWAP"; do
  [[ $t =~ ^([01][0-9]|2[0-3]):[0-5][0-9]$ ]] || { echo "run-window: '$t' is not HH:MM" >&2; exit 64; }
done
for d in $DAYS; do
  [[ $d =~ ^[1-7]$ ]] || { echo "run-window: weekday '$d' is not 1-7" >&2; exit 64; }
done
[ -z "${AMB_WINDOW_TZ:-}" ] || export TZ=$AMB_WINDOW_TZ
if [ -n "${AMB_WINDOW_NOW:-}" ]; then NOW=$AMB_WINDOW_NOW; else NOW=$(date '+%Y-%m-%d %H:%M'); fi
DOW=$(date -d "$NOW" +%u) || { echo "run-window: cannot read '$NOW'" >&2; exit 64; }
HM=${NOW#* }
mins() { echo $((10#${1%:*} * 60 + 10#${1#*:})); }
closed() { echo "WINDOW closed $1"; exit 1; }

case " $DAYS " in *" $DOW "*) ;; *) closed "weekday $DOW is not in the allowed weekdays ($DAYS)" ;; esac
[ "$(mins "$HM")" -ge "$(mins "$FROM")" ] || closed "$HM is before $FROM"
LIMIT=$LAST_START
[ "$MODE" = swap ] && LIMIT=$LAST_SWAP
[ "$(mins "$HM")" -le "$(mins "$LIMIT")" ] || closed "$HM is after $LIMIT, the last time to $MODE"
echo "WINDOW ok"
