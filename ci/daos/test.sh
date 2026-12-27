#!/bin/bash
# Runs inside the container: builds and runs the real-DAOS test suites.
#
#   ci/daos/test.sh build              compile both test binaries and the
#                                      unit tests
#   ci/daos/test.sh fork               run the fork detection unit tests
#   ci/daos/test.sh real_daos          run one suite
#   ci/daos/test.sh real_daos_obj      ... and compare the exported symbols
#                                      with the recorded list
#   ci/daos/test.sh repeat <case> <n>  run one case of real_daos <n> times
#   ci/daos/test.sh                    all of the above

set -euo pipefail

: "${DAOS_VERSION:?the image sets DAOS_VERSION}"
# The checkout is mounted read-only and has no Cargo.lock; build from a copy.
# A fresh copy each time, so files deleted from the checkout do not linger
# (the build output is in /build/target and stays).
rm -rf /build/src
mkdir -p /build/src
tar -C /src --exclude=./target --exclude=./.git -cf - . | tar -C /build/src -xf -
cd /build/src
export CARGO_TARGET_DIR=/build/target
# A toolchain of its own instead of the one in the image: rustup replaces a
# toolchain by renaming its directories, and on OverlayFS a rename of a
# directory that belongs to a layer of the image can fail with EXDEV. The
# rustup and cargo commands themselves are still those of the image.
export RUSTUP_HOME=/build/rustup
export CRT_MRC_ENABLE=0
export DAOS_POOL=${DAOS_POOL:-tank}
export DAOS_CONT=${DAOS_CONT:-posix}
export RUST_DAOS_REQUIRE_REAL=1
# The exact release: 2.6.4 and 2.6.5 differ in their MR cache settings.
export RUST_DAOS_EXPECT_DAOS=$DAOS_VERSION
# start.sh gives the servers no client_env_vars.
export RUST_DAOS_SERVER_CLIENT_ENV=
export D_LOG_FILE=/var/log/daos/client.log
export D_LOG_MASK=${D_LOG_MASK:-ERR}
# The fork detection must use the page the kernel clears in children.
export RUST_DAOS_REQUIRE_WIPE=1
# Print what each case printed, also when it passes: some cases record what
# this release does (the bytes after a resize, what a reader of a replaced
# file gets), and the job log is where that is kept.
export RUST_DAOS_SHOW_OUTPUT=1
# The suites are built with the event queues: a run without them fails, and
# so does a run whose test beside a waiting poll observed nothing. Each case
# writes a client log of its own there and sets its own D_LOG_FILE and
# D_LOG_MASK for that.
export RUST_DAOS_REQUIRE_EQ=1
export RUST_DAOS_REQUIRE_OVERLAP=1
export RUST_DAOS_EQ_LOG_DIR=/build/eq-logs
mkdir -p "$RUST_DAOS_EQ_LOG_DIR"

# The image is rebuilt only when its Dockerfile changes, so its stable
# toolchain can be months old; the other CI jobs use the current stable.
build() {
    rustup toolchain install stable --no-self-update --profile minimal \
        --component rustfmt,clippy
    rustc --version
    # The C compiler builds the probe library of real_daos. The job runs as
    # root in its own container, so it can add one if the image lacks it.
    if ! command -v "${CC:-cc}" >/dev/null; then
        dnf -y install gcc
    fi
    cargo test --no-run --lib --features eq --test real_daos --test real_daos_obj
}
fork() { cargo test --lib fork::tests::; }
# The stacks of every process that crashed, from the core files that up.sh
# asked for. A core file is named core.<pid>.<program, with ! for />. It goes
# to the logs together with the program.
stacks() {
    local core pid exe
    for core in /var/cores/core.*; do
        [ -e "$core" ] || continue
        command -v gdb >/dev/null || dnf -y -q install gdb >/dev/null
        exe=${core##*/core.}
        pid=${exe%%.*}
        exe=${exe#*.}
        exe=${exe//!//}
        echo "== $core of $exe"
        gdb -batch -nx -ex 'info registers' -ex 'x/8i $pc' -ex 'info threads' \
            -ex 'thread apply all backtrace' -ex 'info sharedlibrary' \
            "$exe" "$core" 2>&1 || true
        gzip -1 -c "$core" >"/var/log/daos/core.$pid.gz" || true
        gzip -1 -c "$exe" >"/var/log/daos/core.$pid.program.gz" || true
        rm -f "$core"
    done
}
# run_suite <suite> [arguments of cargo test...]
run_suite() {
    if ! cargo test --features eq --test "$@"; then
        stacks
        return 1
    fi
}
suite() {
    if [ "$1" != real_daos_obj ]; then
        run_suite "$1"
        return
    fi
    # The symbols this library exports, against the recorded list, which is
    # the same for DAOS 2.6.0 to 2.8.1.
    local seen=/build/symbols-seen.txt recorded=abi/symbols-installed.txt
    rm -f "$seen"
    # diff compares the two lists below. The job runs as root in its own
    # container, so it can add diffutils if the image lacks it.
    if ! command -v diff >/dev/null; then
        dnf -y install diffutils
    fi
    RUST_DAOS_SYMBOLS_OUT=$seen run_suite "$1"
    diff -u "$recorded" "$seen"
    echo "symbols of DAOS $DAOS_VERSION match $recorded"
}

# A crash or a hang that depends on the timing of threads can stay away from
# a single run. The output of a run that passed is left out.
repeat() {
    local i
    unset RUST_DAOS_SHOW_OUTPUT
    for ((i = 1; i <= $2; i++)); do
        echo "run $i of $2"
        run_suite real_daos -- --exact "$1"
    done
}

case ${1:-all} in
build) build ;;
fork) fork ;;
real_daos | real_daos_obj) suite "$1" ;;
repeat) repeat "$2" "$3" ;;
all)
    build
    fork
    suite real_daos
    suite real_daos_obj
    ;;
*)
    echo "unknown step: $1" >&2
    exit 2
    ;;
esac
