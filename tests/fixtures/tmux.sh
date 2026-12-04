#!/bin/sh
# Fake tmux client for yamato's private server. The test owns the socket listener, so this script
# only emulates the commands and output formats yamato uses.
set -eu
root=$(dirname "$0")
printf '%s\n' "$*" >> "$root/tmux.calls"
mkdir -p "$root/tmux.sessions"
while test "$#" -gt 0; do
  case "$1" in
    -V) printf '%s\n' 'tmux 3.8'; exit 0 ;;
    -S|-f) shift 2 ;;
    *) break ;;
  esac
done
target() { printf '%s' "$1" | sed -e 's/^=//' -e 's/:.*//'; }
case "$1" in
  new-session)
    if test -f "$root/fail-launch"; then printf '%s\n' 'tmux launch refused' >&2; exit 1; fi
    printf '0|' > "$root/tmux.sessions/$4"
    ;;
  list-panes)
    if test -f "$root/disconnected"; then printf '%s\n' 'lost server' >&2; exit 1; fi
    printf '%s\n' 'unrelated|0|0|0|' 'short|line'
    for session in "$root"/tmux.sessions/*; do
      test -f "$session" || continue
      name=$(basename "$session")
      printf '%s|1|0|0|\n' "$name"
      printf '%s|0|0|%s\n' "$name" "$(cat "$session")"
    done
    ;;
  kill-session) rm -f "$root/tmux.sessions/$(target "$3")" ;;
  send-keys) : ;;
  capture-pane) printf 'one\ntwo\nthree\n\n\n\n' ;;
  attach-session) exit 0 ;;
  *) exit 2 ;;
esac
