#!/bin/sh
# Fake agent provider CLI. Runtimes in the default tests never run it, except for its version.
case "${1:-}" in
  --version) printf '%s\n' 'provider fixture 1.0' ;;
esac
