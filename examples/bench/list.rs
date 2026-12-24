// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Listings: keys of an object per batch size, and entries of a directory.

use std::os::unix::ffi::OsStrExt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use daos::obj::{ObjectType, OpenMode};

use crate::util::*;

/// `f(i)` for every i below `n`, on 16 threads.
fn spread(n: u64, f: impl Fn(u64) -> daos::Result<()> + Sync) -> Res<()> {
    let next = AtomicU64::new(0);
    std::thread::scope(|s| {
        let workers: Vec<_> = (0..16)
            .map(|_| {
                s.spawn(|| -> daos::Result<()> {
                    loop {
                        let i = next.fetch_add(1, Ordering::Relaxed);
                        if i >= n {
                            return Ok(());
                        }
                        f(i)?;
                    }
                })
            })
            .collect();
        for w in workers {
            w.join().map_err(|_| "a thread panicked")??;
        }
        Ok(())
    })
}

/// What a listing returned is what was made; a key may come twice when
/// `repeats` says so.
fn expect(
    what: &str,
    mut seen: Vec<Vec<u8>>,
    want: impl Iterator<Item = String>,
    repeats: bool,
) -> Res<()> {
    seen.sort_unstable();
    if repeats {
        seen.dedup();
    }
    // The names have leading zeros: their order is that of their numbers.
    if !want.map(String::into_bytes).eq(seen) {
        return Err(format!("{what}: the listing is not what was made").into());
    }
    Ok(())
}

pub fn run(args: &Args) -> Res<()> {
    let keys: u64 = args.get("keys", 20_000)?;
    let entries: u64 = args.get("entries", 5_000)?;
    let rounds: u32 = args.get("rounds", 1)?;
    for name in args.list::<String>("class", "SX")? {
        let cl = class(&name)?;
        let f = Fixture::new(args, posix(cl))?;
        if keys > 0 {
            let obj = f.cont().object(
                oid(f.cont(), ObjectType::MultiHashed, cl)?,
                OpenMode::ReadWrite,
            )?;
            spread(keys, |i| {
                obj.put_single(None, format!("key-{i:08}").as_bytes(), b"a", b"v")
            })?;
            for round in 0..rounds {
                for (n, bytes) in [(128u32, 64 * KIB), (512, 256 * KIB), (1024, MIB)] {
                    let mut seen: Vec<Vec<u8>> = Vec::with_capacity(keys as usize);
                    let mut batches = 0u64;
                    let m = measure(|| {
                        let t = Instant::now();
                        let mut it = obj.dkeys()?.batch_size(n, bytes);
                        while let Some(b) = it.next_batch()? {
                            batches += 1;
                            for k in b {
                                seen.push(k.to_vec());
                            }
                        }
                        Ok(vec![t.elapsed().as_nanos() as u64])
                    })?;
                    let all = seen.len() as u64;
                    expect(&name, seen, (0..keys).map(|i| format!("key-{i:08}")), true)?;
                    f.line("list")?
                        .s("class", &name)
                        .n("groups", obj.id().groups())
                        .n("round", round)
                        .s("what", "dkeys")
                        .n("batch_keys", n)
                        .n("batch_bytes", bytes)
                        .n("keys", keys)
                        .n("repeated", all - keys)
                        .n("batches", batches)
                        .n(
                            "keys_per_s",
                            format!("{:.0}", all as f64 / m.wall.as_secs_f64()),
                        )
                        .timed(&m, 0)
                        .print();
                }
            }
            obj.close()?;
        }
        if entries > 0 {
            let dfs = f.cont().mount_dfs()?;
            // The crate makes no directory of an erasure-code class; there
            // the directory has the class it inherits. The line says which.
            if matches!(
                cl.redundancy(),
                Some(daos::obj::ClassRedundancy::ErasureCode { .. })
            ) {
                dfs.create_dir("/d")?;
            } else {
                dfs.create_dir_with("/d", cl)?;
            }
            let dir_class = format!("{:?}", dfs.layout("/d")?.object_class);
            spread(entries, |i| dfs.write(&format!("/d/{i:08}"), b"x"))?;
            for round in 0..rounds {
                for what in ["read_dir", "file_type_of", "metadata", "read_dir_plus"] {
                    let mut seen: Vec<Vec<u8>> = Vec::with_capacity(entries as usize);
                    let m = measure(|| {
                        let t = Instant::now();
                        if what == "read_dir_plus" {
                            for e in dfs.read_dir_plus("/d")? {
                                seen.push(e?.0.file_name().as_bytes().to_vec());
                            }
                        } else {
                            let mut it = dfs.read_dir("/d")?;
                            while let Some(e) = it.next() {
                                let e = e?;
                                seen.push(e.file_name().as_bytes().to_vec());
                                match what {
                                    "file_type_of" => {
                                        it.file_type_of(&e)?;
                                    }
                                    "metadata" => {
                                        dfs.metadata(&e.path())?;
                                    }
                                    _ => {}
                                }
                            }
                        }
                        Ok(vec![t.elapsed().as_nanos() as u64])
                    })?;
                    expect(what, seen, (0..entries).map(|i| format!("{i:08}")), false)?;
                    f.line("list")?
                        .s("dir_class", &dir_class)
                        .n("round", round)
                        .s("what", what)
                        .n("entries", entries)
                        .n("ns_per_entry", m.wall.as_nanos() as u64 / entries)
                        .timed(&m, 0)
                        .print();
                }
            }
            dfs.close(T)?;
            drop(dfs);
        }
        f.finish()?;
    }
    Ok(())
}
