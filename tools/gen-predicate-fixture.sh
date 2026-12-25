#!/bin/sh
# Copyright (c) 2026 Jihyeon Gim
# SPDX-License-Identifier: MIT OR Apache-2.0
#
# Record the answers of the six error predicates of a released version in
# abi/predicates-<ref>.txt, for the error variants that 0.1 has. The
# predicates of a release never change their answers; a test in src/error.rs
# compares the current code with abi/predicates-v0.1.0.txt, and holds the
# answers for later variants itself (VARIANTS_ADDED_AFTER_0_1).
#
# Usage: tools/gen-predicate-fixture.sh <ref> [<output>]
#   <ref>     tag or commit, for example v0.1.0
#   <output>  file to write; default abi/predicates-<ref>.txt. An existing
#             file is kept unless FORCE=1.
#
# The tree of <ref> is exported to a temporary directory, the generator in
# tools/predicate-fixture-gen.rs is appended to its src/error.rs (it needs the
# crate-private constructors), and its ignored test prints the table.

set -eu

[ $# -ge 1 ] && [ $# -le 2 ] || { echo "usage: $0 <ref> [<output>]" >&2; exit 2; }
ref=$1
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/.." && pwd)
out=${2:-$root/abi/predicates-$ref.txt}

if [ -e "$out" ] && [ "${FORCE:-0}" != 1 ]; then
	echo "$out exists; the answers of a release are never regenerated (FORCE=1 overrides)" >&2
	exit 1
fi

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

git -C "$root" archive "$ref" | tar -x -C "$work"
cat "$here/predicate-fixture-gen.rs" >>"$work/src/error.rs"
(
	cd "$work"
	CARGO_TARGET_DIR="$work/target" cargo test --quiet --lib -- \
		--ignored --nocapture --test-threads=1 predicate_fixture_gen::print
) >"$work/log.txt"

awk '
	/^END predicates$/ { on = 0 }
	on { print }
	/BEGIN predicates$/ { on = 1 }
' "$work/log.txt" >"$work/table.txt"

[ -s "$work/table.txt" ] || { echo "no table in the test output" >&2; cat "$work/log.txt" >&2; exit 1; }
{
	echo "# Answers of the error predicates, written by tools/gen-predicate-fixture.sh."
	echo "# Bits: not_found already_exists permission_denied busy tx_restart no_handle."
	echo "# der <value> <name or -> <bits> | dfs <errno> <bits> | local <variant> <bits>"
	cat "$work/table.txt"
} >"$out"
echo "wrote $out ($(wc -l <"$work/table.txt") subjects)"
