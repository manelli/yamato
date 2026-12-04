#!/bin/sh
# Fake Herdr Core CLI. It implements only the responses yamato's adapter reads, keeps state next
# to itself, and changes behavior when the named flag files exist.
set -eu
root=$(dirname "$0")
printf '%s\n' "$*" >> "$root/hc.calls"
launch_label() {
  for current in "$@"; do
    case "$current" in yamato_launch=*) printf '%s' "${current#yamato_launch=}" ;; esac
  done
}
case "$1" in
  --version) printf '%s\n' 'hc fixture 0.1.23' ;;
  run)
    if test -f "$root/fail-launch"; then printf '%s\n' 'launch refused' >&2; exit 1; fi
    launch=$(launch_label "$@")
    n=$(( $(cat "$root/hc.launches" 2>/dev/null | wc -l) + 1 ))
    ref="t$n"
    printf '%s\n' "$ref" >> "$root/hc.launches"
    printf '%s\n' "$ref" > "$root/$launch"
    printf '%s\n' "$*" > "$root/$ref.args"
    if test -f "$root/lose-receipt"; then rm "$root/lose-receipt"; exit 1; fi
    if test -f "$root/bad-receipt"; then ref="../$ref"; fi
    printf '{"address":"%s","state":"live"}\n' "$ref"
    ;;
  ls)
    if test -f "$root/disconnected"; then printf '%s\n' 'server unavailable' >&2; exit 1; fi
    if test -f "$root/garbage"; then printf '%s\n' 'not json'; exit 0; fi
    launch=$(launch_label "$@")
    if ! test -f "$root/$launch"; then printf '{"terminals":[]}\n'; exit 0; fi
    ref=$(cat "$root/$launch")
    state=$(cat "$root/$ref.state" 2>/dev/null || printf live)
    code=$(cat "$root/$ref.exit" 2>/dev/null || printf null)
    terminal=$(printf '{"address":"%s","state":"%s","exit_code":%s}' "$ref" "$state" "$code")
    if test -f "$root/duplicate"; then
      printf '{"terminals":[%s,%s,{"address":"remote:t9","state":"live"}]}\n' "$terminal" "$terminal"
    else
      printf '{"terminals":[%s,{"address":"remote:t9","state":"live"}]}\n' "$terminal"
    fi
    ;;
  kill) printf finished > "$root/$3.state"; printf '{}\n' ;;
  interrupt) printf '{}\n' ;;
  read) printf 'first\nsecond\nthird\n\n\n\n' ;;
  attach) exit 0 ;;
  *) exit 2 ;;
esac
