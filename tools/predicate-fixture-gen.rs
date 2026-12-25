// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0
//
// Appended to src/error.rs of a tagged tree by tools/gen-predicate-fixture.sh.
// Prints the answers of the six error predicates for every subject: each DER
// code of the table plus 0, 7777 and i32::MAX, each errno from 0 to 200 from
// DFS, and one value of every other variant that 0.1 has. The answers for
// variants added later are written by hand in src/error.rs. Bit order:
// not_found already_exists permission_denied busy tx_restart no_handle.

#[cfg(test)]
mod predicate_fixture_gen {
    use super::*;

    fn bits(e: &Error) -> String {
        [
            e.is_not_found(),
            e.is_already_exists(),
            e.is_permission_denied(),
            e.is_busy(),
            e.is_tx_restart(),
            e.is_no_handle(),
        ]
        .iter()
        .map(|b| if *b { '1' } else { '0' })
        .collect()
    }

    fn locals() -> Vec<(&'static str, Error)> {
        vec![
            (
                "LibraryNotFound",
                Error::LibraryNotFound {
                    tried: vec!["libdfs.so".into()],
                    reason: "x".into(),
                },
            ),
            (
                "MissingSymbol",
                Error::MissingSymbol {
                    name: "dfs_mount",
                    library: "libdfs.so".into(),
                },
            ),
            ("UnsupportedPlatform", Error::UnsupportedPlatform),
            (
                "ShortRead",
                Error::ShortRead {
                    path: "/".into(),
                    offset: 0,
                    wanted: 2,
                    got: 1,
                },
            ),
            (
                "InvalidPath",
                Error::InvalidPath {
                    path: "x".into(),
                    reason: "x",
                },
            ),
            ("InvalidArgument", Error::InvalidArgument("x")),
            ("NotUtf8", Error::NotUtf8 { bytes: vec![0xff] }),
            (
                "BufferTooSmall",
                Error::BufferTooSmall {
                    op: "daos_kv_get",
                    needed: 1,
                },
            ),
            ("Unsupported", Error::Unsupported { what: "x" }),
            (
                "Forked",
                Error::Forked {
                    created_pid: 1,
                    current_pid: 2,
                },
            ),
            ("Closed", Error::Closed),
            ("Busy", Error::busy(1, 0)),
            ("NotInitialized", Error::NotInitialized),
            ("AlreadyInitialized", Error::AlreadyInitialized),
            (
                "Conflict",
                Error::Conflict {
                    what: "system",
                    existing: "a".into(),
                    requested: "b".into(),
                },
            ),
        ]
    }

    #[test]
    #[ignore]
    fn print() {
        println!("BEGIN predicates");
        let mut values: Vec<i32> = DER_TABLE.iter().map(|e| e.0).collect();
        values.extend([0, 7777, i32::MAX]);
        for v in values {
            let name = DER_TABLE.iter().find(|e| e.0 == v).map_or("-", |e| e.1);
            println!("der {v} {name} {}", bits(&Error::daos("x", -v)));
        }
        for n in 0..=200 {
            println!("dfs {n} {}", bits(&Error::dfs("x", n, "/")));
        }
        for (name, e) in locals() {
            println!("local {name} {}", bits(&e));
        }
        println!("END predicates");
    }
}
