#!/bin/bash
# Runs inside the container: builds and runs the real-DAOS test suites.
#
#   ci/daos/test.sh build              compile both test binaries and the
#                                      unit tests
#   ci/daos/test.sh fork               run the fork detection unit tests
#   ci/daos/test.sh real_daos          run one suite
#   ci/daos/test.sh real_daos_obj      ... and compare the exported symbols
#                                      with the list recorded for the release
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
suite() {
    if [ "$1" != real_daos_obj ]; then
        cargo test --features eq --test "$1"
        return
    fi
    # The symbols this library exports, against the list recorded for the
    # release (abi/symbols-installed-<version>[-<package release>].txt).
    local seen=/build/symbols-seen.txt recorded f
    rm -f "$seen"
    # diff compares the two lists below. The job runs as root in its own
    # container, so it can add diffutils if the image lacks it.
    if ! command -v diff >/dev/null; then
        dnf -y install diffutils
    fi
    RUST_DAOS_SYMBOLS_OUT=$seen cargo test --features eq --test "$1"
    recorded=
    for f in abi/symbols-installed-"$DAOS_VERSION".txt abi/symbols-installed-"$DAOS_VERSION"-*.txt; do
        if [ -f "$f" ]; then
            recorded=$f
            break
        fi
    done
    if [ -z "$recorded" ]; then
        echo "no abi/symbols-installed file for DAOS $DAOS_VERSION" >&2
        exit 1
    fi
    diff -u "$recorded" "$seen"
    echo "symbols of DAOS $DAOS_VERSION match $recorded"
}

case ${1:-all} in
build) build ;;
fork) fork ;;
real_daos | real_daos_obj) suite "$1" ;;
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
