#!/bin/sh
# Fake Rex CLI. Sessions and blocks get deterministic UUID-shaped IDs and keep state next to the
# script. Flag files switch on the failure modes the adapter checks.
set -eu
root=$(dirname "$0")
printf '%s\n' "$*" >> "$root/rex.calls"
mkdir -p "$root/rex.sessions"
while test "$#" -gt 0; do
  case "$1" in
    --autostart=false) shift ;;
    -S) shift 2 ;;
    *) break ;;
  esac
done
case "$1" in
  version) printf '{"rex_version":"1.0.1"}\n' ;;
  new)
    if test -f "$root/fail-launch"; then printf '%s\n' 'rex launch refused' >&2; exit 1; fi
    n=$(( $(ls "$root/rex.sessions" | wc -l) + 1 ))
    session=$(printf 'session:00000000-0000-4000-8000-%012d' "$n")
    block=$(printf 'block:00000000-0000-4000-9000-%012d' "$n")
    printf '%s %s\n' "$session" "$block" > "$root/rex.sessions/$2"
    printf live > "$root/$block.state"
    if test -f "$root/empty-receipt"; then
      printf '{"session_id":"%s","initial_windows":[]}\n' "$session"
    else
      printf '{"session_id":"%s","initial_windows":[{"block_ids":["%s"]}]}\n' "$session" "$block"
    fi
    ;;
  ls)
    printf '{"sessions":['
    separator=''
    for file in "$root"/rex.sessions/*; do
      test -f "$file" || continue
      session=$(cut -d' ' -f1 "$file")
      if test -f "$root/bad-session"; then session=session:bad; fi
      printf '%s{"label":"%s","session_id":"%s"}' "$separator" "$(basename "$file")" "$session"
      separator=','
      if test -f "$root/duplicate"; then
        printf ',{"label":"%s","session_id":"%s"}' "$(basename "$file")" "$(cut -d' ' -f1 "$file")"
      fi
    done
    printf ']}\n'
    ;;
  block)
    case "$2" in
      ls)
        block=$(grep -h "^$4 " "$root"/rex.sessions/* | cut -d' ' -f2)
        if test -f "$root/bad-block"; then block=block:bad; fi
        creator=com.superlogical.terminal
        if test -f "$root/not-terminal"; then creator=com.superlogical.browser; fi
        if test -f "$root/no-blocks"; then printf '{"blocks":[]}\n'; exit 0; fi
        printf '{"blocks":[{"block_id":"%s","creator_name":"%s"}]}\n' "$block" "$creator"
        ;;
      call)
        case "$(cat "$root/$6.state")" in
          live) printf '{"child":{"pid":42},"last_exit":null}\n' ;;
          exited*) printf '{"child":null,"last_exit":{"exit_code":%s}}\n' "$(cut -d' ' -f2 "$root/$6.state")" ;;
          *) printf '{"child":null,"last_exit":null}\n' ;;
        esac
        ;;
      close) printf 'exited 0' > "$root/$5.state" ;;
    esac
    ;;
  send-key) : ;;
  capture) printf 'alpha\nbeta\n' ;;
  *) exit 2 ;;
esac
