# Contributing

Thank you for helping. This file says how contributions are accepted and how
to run the checks.

## License of contributions

By submitting a contribution you agree that it is licensed under
MIT OR Apache-2.0, and you additionally consent to the project
relicensing your contribution under the BSD-2-Clause-Patent license, so
that the code can be offered to the DAOS project.

## Sources you may use

This crate is written from the DAOS headers and sources only
(https://github.com/daos-stack/daos). Do not read,
copy or adapt code from other Rust DAOS bindings (for example `daos-rs`,
`daoxide`, `daos-rust-bind`), which are licensed GPL-3.0, when you work on
this crate. Say in a pull request which DAOS files and tags you used.

## Developer Certificate of Origin

Every commit must carry a sign-off line certifying the
[Developer Certificate of Origin 1.1](https://developercertificate.org/):

```
Signed-off-by: Your Name <you@example.com>
```

`git commit -s` adds it. This applies from the first commit of the
repository; CI rejects pull requests with unsigned commits.

## Checks to run locally

Unset `DAOS_POOL`, `DAOS_CONT` and `RUST_DAOS_REQUIRE_REAL` first.
`cargo test` includes the suites for a DAOS system, and these run where the
variables are set.

```sh
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
RUST_DAOS_REQUIRE_MOCK=1 cargo test --all-features   # unit, mem backends, C mock, subprocess tests
cargo test --no-default-features
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features
cargo +1.77 check --all-features --all-targets     # MSRV
```

With a DAOS system, a pool for tests and a POSIX container made for the run in
the relaxed mode
([tests/README.md](tests/README.md#running-the-suites-against-daos) tells what
the suites need and what they remove):

```sh
CRT_MRC_ENABLE=0 DAOS_POOL=<pool> DAOS_CONT=<posix container> \
    RUST_DAOS_REQUIRE_REAL=1 cargo test --features eq --test real_daos
# creates and destroys rust-daos-test-* containers in <pool>
CRT_MRC_ENABLE=0 DAOS_POOL=<pool> RUST_DAOS_REQUIRE_REAL=1 \
    cargo test --features eq --test real_daos_obj
```

Without `--features eq` the cases with event queues are not built.

CI runs both suites against DAOS 2.6.4, 2.6.5, 2.8.0 and 2.8.1 in containers
(job `real-daos`), and once a month against 2.6.0 to 2.6.3; [tests/README.md](tests/README.md#real-daos-tests-on-ci) says
how it works and how to start the same container locally.

The C mock (`tests/mock`) needs a C compiler (`cc`, or `CC`).

Header checks against a DAOS checkout (the second one needs a C compiler and the
UUID development headers):

```sh
tools/check-headers.sh ~/src/daos v2.6.4 v2.8.1      # prototype and macro snapshot
tools/abi-probe/run.sh ~/src/daos v2.6.4 v2.8.1      # writes abi/layout-<tag>.txt
cargo test --lib abi_layout_matches_probe_files      # compares those files with the crate
git diff -- abi/
```

## Changes to the FFI declarations

Any new or changed declaration transcribed from DAOS headers needs, in the
pull request text, the header `file:line` at a 2.6 tag and at a 2.8 tag. Update
in the same pull request:

- `abi/prototypes.txt` (`tools/check-headers.sh --print --dir <include> <tag>`),
- the ABI probe and its outputs (`tools/abi-probe/run.sh`, `abi/layout-*.txt`),
- `abi/symbols.txt` when a symbol is added to the `raw_api!` list, and with it
  `abi/symbols-installed.txt`: the case `symbols` of `real_daos_obj` writes such
  a list to the file named by `RUST_DAOS_SYMBOLS_OUT`, and CI compares it with
  the recorded one,
- the C mock (`tests/mock/libdfs_mock.c`, `tests/mock/libdaos_mock.c`),
- `src/der_table.rs` and `abi/der2errno-*.txt` when error codes change
  (`tools/gen-der-table.sh`), then the class of each new code (see below).

## Error classes

`abi/error-classes.txt` lists the class of every DER code and of the errnos
DFS returns that are not `Other`. To classify a new code, or to change a
class, edit that list (with the reason in a comment when the class differs
from DAOS's own errno) and rerun `tools/gen-error-classes.sh`, which writes
`src/class_table.rs`. A unit test fails when the generated table and the list
differ.

## Answers of the error predicates

`is_not_found`, `is_already_exists`, `is_permission_denied`, `is_busy`,
`is_tx_restart` and `is_no_handle` answer as they did in 0.1.0 for every DER
code, errno and variant. `abi/predicates-v0.1.0.txt` records those answers
(`tools/gen-predicate-fixture.sh v0.1.0`) and a unit test compares the
current code with it. The file of a released version is never regenerated.
A DER code added to the table later gets its expected answers by hand in
`ADDED_AFTER_0_1` in `src/error.rs`, a new variant in
`VARIANTS_ADDED_AFTER_0_1`.

## Style

- No `unsafe` block without a `// SAFETY:` comment; the crate denies
  `unsafe_op_in_unsafe_fn`.
- Source files start with the copyright and SPDX lines used in `src/lib.rs`;
  files with transcribed declarations add the DAOS notice line.
- Public API changes are noted in `CHANGELOG.md`.
