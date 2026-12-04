#!/bin/sh
# Measures line coverage of yamato's source with LLVM instrumentation, then fails unless every
# line of product code ran. Test modules (tests.rs, testing.rs and tests/) are not measured.
# Requires the llvm-tools-preview rustup component. Extra arguments go to cargo test.
set -eu
cd "$(dirname "$0")/.."
root=$PWD
host=$(rustc -vV | sed -n 's/^host: //p')
tools="$(rustc --print sysroot)/lib/rustlib/$host/bin"
test -x "$tools/llvm-cov" || {
    echo "llvm-cov not found; run: rustup component add llvm-tools-preview" >&2
    exit 1
}
target="${CARGO_TARGET_DIR:-$root/target}/coverage"
mkdir -p "$target"
target=$(cd "$target" && pwd)
rm -rf "$target/profiles"
mkdir "$target/profiles"
export CARGO_TARGET_DIR="$target"
export RUSTFLAGS="-C instrument-coverage"
# Every process, including the daemons and bridges the end-to-end tests start, writes a profile.
export LLVM_PROFILE_FILE="$target/profiles/yamato-%p-%m.profraw"

cargo test --locked --all-targets "$@"
objects="--object $target/debug/yamato"
for object in $(cargo test --locked --all-targets --no-run --message-format=json "$@" |
    sed -n 's/.*"executable":"\([^"]*\)".*/\1/p'); do
    objects="$objects --object $object"
done
"$tools/llvm-profdata" merge -sparse "$target"/profiles/*.profraw -o "$target/yamato.profdata"
# Measure only this repository's sources, not the toolchain's or dependencies'.
ignore="(/rustc/|/registry/src/|/git/checkouts/|^$root/tests/|/tests\\.rs\$|/testing\\.rs\$)"
# shellcheck disable=SC2086 # Each object is a separate option.
"$tools/llvm-cov" export --format=lcov --instr-profile="$target/yamato.profdata" \
    --ignore-filename-regex="$ignore" $objects > "$target/lcov.info"
# shellcheck disable=SC2086
"$tools/llvm-cov" report --instr-profile="$target/yamato.profdata" \
    --ignore-filename-regex="$ignore" $objects | tee "$target/report.txt"
echo "LCOV data: $target/lcov.info"
awk '$1 == "TOTAL" { missed = $9 } END {
    if (missed != 0) { print missed " lines of product code never ran" > "/dev/stderr"; exit 1 }
}' "$target/report.txt"
