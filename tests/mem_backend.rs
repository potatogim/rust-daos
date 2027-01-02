// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Public API over the in-memory backend (feature `mock`). No DAOS needed.

mod common;

use std::io::Write as _;
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::Duration;

use daos::mock::MemDfs;
use daos::{ConnectOptions, Dfs, Error, OpenOptions};

fn mount() -> (Arc<MemDfs>, Dfs) {
    let mem = Arc::new(MemDfs::new());
    let dfs = Dfs::connect_mock(mem.clone()).unwrap();
    (mem, dfs)
}

fn errno(e: &Error) -> Option<i32> {
    e.raw_os_error()
}

/// The requests that look a directory or another entry up.
fn lookups(m: &MemDfs) -> u64 {
    m.calls("dfs_lookup") + m.calls("dfs_lookup_rel")
}

#[test]
fn write_then_read_back() {
    let (_m, dfs) = mount();
    let data: Vec<u8> = (0..100_000u32).map(|i| (i % 251) as u8).collect();
    dfs.write("/a/b/c.bin", &data).unwrap();
    assert_eq!(dfs.read("/a/b/c.bin").unwrap(), data);
    let md = dfs.metadata("/a/b/c.bin").unwrap();
    assert!(md.is_file());
    assert_eq!(md.len(), data.len() as u64);
    assert!(dfs.metadata("/a/b").unwrap().is_dir());
    assert!(dfs.metadata("/").unwrap().is_dir());
    assert_eq!(md.mode() & 0o777, 0o644);
}

#[test]
fn reads_short_eof_and_zero_length() {
    let (m, dfs) = mount();
    dfs.write("/f", b"hello").unwrap();
    let f = dfs.open("/f").unwrap();
    let mut buf = [0u8; 10];
    assert_eq!(f.read_at(&mut buf, 0).unwrap(), 5);
    assert_eq!(&buf[..5], b"hello");
    assert_eq!(f.read_at(&mut buf, 3).unwrap(), 2);
    assert_eq!(f.read_at(&mut buf, 10).unwrap(), 0);
    match f.read_exact_at(&mut buf, 0) {
        Err(Error::ShortRead { wanted, got, .. }) => {
            assert_eq!((wanted, got), (10, 5));
        }
        other => panic!("{other:?}"),
    }
    let before = m.calls("dfs_read");
    assert_eq!(f.read_at(&mut [], 0).unwrap(), 0);
    assert_eq!(
        m.calls("dfs_read"),
        before,
        "zero-length read makes no call"
    );
    let mut out = [0u8; 3];
    assert_eq!(dfs.read_range_into("/f", 1, &mut out).unwrap(), 3);
    assert_eq!(&out, b"ell");
}

#[test]
fn sparse_and_positional_writes() {
    let (_m, dfs) = mount();
    let f = dfs.create("/s").unwrap();
    f.write_all_at(b"xy", 10).unwrap();
    assert_eq!(f.size().unwrap(), 12);
    let mut buf = [1u8; 12];
    f.read_exact_at(&mut buf, 0).unwrap();
    assert_eq!(&buf[..10], &[0u8; 10]);
    assert_eq!(&buf[10..], b"xy");
    assert_eq!(f.metadata().unwrap().len(), 12);
    f.close().unwrap();
}

#[test]
fn open_errors() {
    let (_m, dfs) = mount();
    let e = dfs.open("/missing").unwrap_err();
    assert!(e.is_not_found());
    assert_eq!(e.kind(), std::io::ErrorKind::NotFound);
    dfs.write("/x", b"1").unwrap();
    let e = dfs
        .open_with("/x", OpenOptions::new().write(true).create_new(true))
        .unwrap_err();
    assert!(e.is_already_exists());
    let e = dfs
        .open_with("/x", OpenOptions::new().create(true))
        .unwrap_err();
    assert!(matches!(e, Error::InvalidArgument(_)));
    let e = dfs.open("/").unwrap_err();
    assert_eq!(errno(&e), Some(libc::EISDIR));
    let e = dfs.open("/x/y").unwrap_err();
    assert_eq!(errno(&e), Some(libc::ENOTDIR));
    assert!(matches!(dfs.open("/a\0b"), Err(Error::InvalidPath { .. })));
    // A write-only handle cannot read; a read-only handle cannot write.
    let w = dfs.open_with("/x", OpenOptions::new().write(true)).unwrap();
    assert_eq!(
        errno(&w.read_at(&mut [0u8; 1], 0).unwrap_err()),
        Some(libc::EPERM)
    );
    let r = dfs.open("/x").unwrap();
    assert_eq!(
        errno(&r.write_all_at(b"z", 0).unwrap_err()),
        Some(libc::EPERM)
    );
}

#[test]
fn create_parents_and_mode() {
    let (_m, dfs) = mount();
    let f = dfs
        .open_with(
            "/p/q/r.txt",
            OpenOptions::new()
                .write(true)
                .create(true)
                .create_parents(true)
                .mode(0o600),
        )
        .unwrap();
    f.write_all_at(b"ok", 0).unwrap();
    drop(f);
    assert_eq!(dfs.metadata("/p/q/r.txt").unwrap().mode() & 0o777, 0o600);
    assert!(dfs.metadata("/p/q").unwrap().is_dir());
}

#[test]
fn writer_streams_at_running_offset() {
    let (_m, dfs) = mount();
    let mut w = dfs.writer("/w/out.bin").unwrap();
    w.write_all(b"abc").unwrap();
    std::io::Write::write_all(&mut w, b"def").unwrap();
    {
        let mut bw = std::io::BufWriter::new(&mut w);
        bw.write_all(b"ghi").unwrap();
        bw.flush().unwrap();
    }
    assert_eq!(w.position(), 9);
    assert_eq!(w.finish().unwrap(), 9);
    assert_eq!(dfs.read("/w/out.bin").unwrap(), b"abcdefghi");
    // A dropped writer leaves the bytes written so far.
    let mut w = dfs.writer("/w/partial").unwrap();
    w.write_all(b"12").unwrap();
    drop(w);
    assert_eq!(dfs.read("/w/partial").unwrap(), b"12");
}

#[test]
fn directories() {
    let (_m, dfs) = mount();
    dfs.create_dir("/d").unwrap();
    assert!(dfs.create_dir("/d").unwrap_err().is_already_exists());
    assert_eq!(
        errno(&dfs.create_dir("/no/such").unwrap_err()),
        Some(libc::ENOENT)
    );
    dfs.create_dir_all("/d/e/f/g/h/i/j/k").unwrap();
    dfs.create_dir_all("/d/e/f").unwrap();
    dfs.create_dir_all("/").unwrap();
    dfs.write("/d/file", b"1").unwrap();
    assert!(dfs
        .create_dir_all("/d/file")
        .unwrap_err()
        .is_already_exists());
    assert!(dfs.exists("/d/e/f/g/h/i/j/k").unwrap());
    assert!(!dfs.exists("/d/nope").unwrap());
    assert!(dfs.try_metadata("/d/file/below").unwrap().is_none());
    assert!(dfs.create_dir("/").unwrap_err().is_already_exists());
}

#[test]
fn removal_rules() {
    let (_m, dfs) = mount();
    dfs.write("/r/a/f1", b"1").unwrap();
    dfs.write("/r/f2", b"2").unwrap();
    assert_eq!(
        errno(&dfs.remove_file("/r").unwrap_err()),
        Some(libc::EISDIR)
    );
    assert_eq!(
        errno(&dfs.remove_dir("/r/f2").unwrap_err()),
        Some(libc::ENOTDIR)
    );
    assert_eq!(
        errno(&dfs.remove_dir("/r").unwrap_err()),
        Some(libc::ENOTEMPTY)
    );
    assert_eq!(
        errno(&dfs.remove_dir_all("/r/f2").unwrap_err()),
        Some(libc::ENOTDIR)
    );
    assert_eq!(errno(&dfs.remove_all("/").unwrap_err()), Some(libc::EBUSY));
    assert_eq!(
        errno(&dfs.remove_dir_all("/").unwrap_err()),
        Some(libc::EBUSY)
    );
    assert!(dfs.remove_file("/r/missing").unwrap_err().is_not_found());
    dfs.remove_file("/r/f2").unwrap();
    dfs.remove_dir_all("/r/a").unwrap();
    dfs.remove_dir("/r").unwrap();
    assert!(!dfs.exists("/r").unwrap());
    dfs.write("/z/file", b"1").unwrap();
    dfs.remove_all("/z/file").unwrap();
    dfs.remove_all("/z").unwrap();
    assert!(!dfs.exists("/z").unwrap());
}

fn names(dfs: &Dfs, dir: &str) -> Vec<String> {
    let mut v: Vec<String> = dfs
        .read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    v.sort();
    v
}

#[test]
fn iteration_sizes() {
    for n in [0usize, 1, 1023, 1024, 1025, 5000] {
        let (m, dfs) = mount();
        let dir = format!("/it{n}");
        dfs.create_dir(&dir).unwrap();
        for i in 0..n {
            dfs.create_dir(&format!("{dir}/e{i:05}")).unwrap();
        }
        let before = m.calls("dfs_iterate");
        let got = names(&dfs, &dir);
        assert_eq!(got.len(), n, "n = {n}");
        let mut want: Vec<String> = (0..n).map(|i| format!("e{i:05}")).collect();
        want.sort();
        assert_eq!(got, want);
        let batches = m.calls("dfs_iterate") - before;
        assert_eq!(
            batches as usize,
            n.div_ceil(1024).max(1),
            "batches for n = {n}"
        );
        assert!(!got.iter().any(|s| s == "." || s == ".."));
    }
    let (_m, dfs) = mount();
    dfs.write("/root-file", b"").unwrap();
    let entries: Vec<_> = dfs
        .read_dir("/")
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    assert_eq!(entries, vec!["/root-file".to_string()]);
}

#[test]
fn iteration_callback_panic_gives_one_error() {
    let (m, dfs) = mount();
    for i in 0..10 {
        dfs.write(&format!("/p/{i}"), b"").unwrap();
    }
    m.set_iterate_null_name(true);
    let mut it = dfs.read_dir("/p").unwrap();
    let first = it.next().unwrap();
    assert_eq!(first.unwrap_err().raw_os_error(), Some(libc::EIO));
    assert!(it.next().is_none());
}

#[test]
fn iteration_zero_progress_safety_net() {
    let (m, dfs) = mount();
    dfs.create_dir("/s").unwrap();
    m.set_iterate_stall(true);
    let mut it = dfs.read_dir("/s").unwrap();
    let before = m.calls("dfs_iterate");
    assert_eq!(
        it.next().unwrap().unwrap_err().raw_os_error(),
        Some(libc::EIO)
    );
    assert_eq!(m.calls("dfs_iterate") - before, 64);
    assert!(it.next().is_none());
}

#[test]
fn iteration_error_is_reported_once() {
    let (m, dfs) = mount();
    dfs.create_dir("/e").unwrap();
    m.fail_next("dfs_iterate", libc::EIO);
    let mut it = dfs.read_dir("/e").unwrap();
    assert!(it.next().unwrap().is_err());
    assert!(it.next().is_none());
}

#[test]
fn create_dir_all_tolerates_a_racing_creator() {
    // Without a cache every directory is looked up from the root.
    let m = Arc::new(MemDfs::new());
    let options = ConnectOptions::new("p", "c").dir_cache_capacity(0);
    let dfs = Dfs::connect_mock_with(m.clone(), &options).unwrap();
    // A racing creator made /race/a between our ENOENT for /race/a/b/c and
    // our own step for /race/a: that step finds the entry and continues
    // because it is a directory.
    dfs.create_dir("/race").unwrap();
    dfs.create_dir("/race/a").unwrap(); // the racing creator
                                        // Our view before the race: lookups of /race/a/b and /race/a miss a.
    m.fail_nth("dfs_lookup_rel", 1, libc::ENOENT, 1);
    m.fail_nth("dfs_lookup_rel", 1, libc::ENOENT, 1);
    let calls = m.calls("dfs_mkdir");
    let looks = (m.calls("dfs_lookup"), m.calls("dfs_lookup_rel"));
    dfs.create_dir_all("/race/a/b/c").unwrap();
    assert_eq!(m.calls("dfs_mkdir") - calls, 2);
    // The parents of c, b and a on the way up, and those of b and c on the
    // way down, with the root in one call and each directory below it in one.
    assert_eq!(m.calls("dfs_lookup") - looks.0, 5);
    // Two looks at a in the same parent, and one at b and at c.
    assert_eq!(m.calls("dfs_lookup_rel") - looks.1, 2 + 2 + 1 + 2 + 3 + 4);
    assert!(dfs.metadata("/race/a/b/c").unwrap().is_dir());
    // Second step races: /race/x is created by us (step 1), the mkdir of
    // /race/x/y (step 2) reports EEXIST. The crate looks up the entry;
    // here nothing exists, so the error is reported instead of hidden.
    let calls = m.calls("dfs_mkdir");
    m.fail_nth("dfs_mkdir", 1, libc::EEXIST, 1);
    let e = dfs.create_dir_all("/race/x/y").unwrap_err();
    assert!(e.is_not_found(), "{e}");
    assert_eq!(m.calls("dfs_mkdir") - calls, 2);
    // Same step when the racing creator really made the directory, after
    // the look for the entry and before the mkdir: success.
    dfs.create_dir("/race/x/y").unwrap();
    let calls = m.calls("dfs_mkdir");
    // After /race and /race/x.
    m.fail_nth("dfs_lookup_rel", 2, libc::ENOENT, 1);
    dfs.create_dir_all("/race/x/y").unwrap();
    assert_eq!(m.calls("dfs_mkdir") - calls, 1);
    // An existing non-directory in the path is EEXIST.
    dfs.write("/race/file", b"").unwrap();
    assert!(dfs
        .create_dir_all("/race/file")
        .unwrap_err()
        .is_already_exists());
}

#[test]
fn dir_cache_eviction_and_stale_retry() {
    let (m, dfs) = mount();
    dfs.write("/c/d/f1", b"1").unwrap();
    let before = lookups(&m);
    dfs.metadata("/c/d/f1").unwrap();
    dfs.metadata("/c/d/f1").unwrap();
    assert_eq!(lookups(&m), before, "parent handle comes from the cache");
    // An ordinary "not found" under a valid cached parent costs one dfs_ostat
    // and keeps the cache.
    let ostats = m.calls("dfs_ostat");
    assert!(dfs.open("/c/d/missing").unwrap_err().is_not_found());
    assert_eq!(m.calls("dfs_ostat"), ostats + 1);
    assert_eq!(lookups(&m), before);
    // ESTALE from a call on a valid handle is reported, not retried.
    m.fail_next("dfs_stat", libc::ESTALE);
    assert_eq!(
        errno(&dfs.metadata("/c/d/f1").unwrap_err()),
        Some(libc::ESTALE)
    );
    assert_eq!(lookups(&m), before);
    // Own remove evicts at or below the path: a directory that another mount
    // makes there is looked up at once, not after a try with the old handle.
    let other = Dfs::connect_mock_with(m.clone(), &ConnectOptions::new("other", "c")).unwrap();
    dfs.remove_dir_all("/c/d").unwrap();
    other.write("/c/d/f2", b"2").unwrap();
    let (before, ostats) = (lookups(&m), m.calls("dfs_ostat"));
    assert_eq!(dfs.read("/c/d/f2").unwrap(), b"2");
    assert!(lookups(&m) > before);
    assert_eq!(m.calls("dfs_ostat"), ostats);
}

/// Two mounts over one tree: B removes and recreates a directory that A has
/// cached. MemDfs, like libdfs, accepts creates through A's stale handle and
/// hides the result, so these checks fail without the crate's validation.
#[test]
fn stale_parent_after_external_remove() {
    let mem = Arc::new(MemDfs::new());
    let a = Dfs::connect_mock_with(mem.clone(), &ConnectOptions::new("pa", "c")).unwrap();
    let b = Dfs::connect_mock_with(mem.clone(), &ConnectOptions::new("pb", "c")).unwrap();
    a.write("/d/f0", b"0").unwrap();
    a.metadata("/d/f0").unwrap(); // caches /d in A
    b.remove_all("/d").unwrap();
    b.create_dir("/d").unwrap();
    // Creates through A reach the new directory.
    a.write("/d/f1", b"1").unwrap();
    a.create_dir("/d/sub").unwrap();
    a.open_with("/d/f2", OpenOptions::new().write(true).create_new(true))
        .unwrap();
    for p in ["/d/f1", "/d/sub", "/d/f2"] {
        assert!(b.exists(p).unwrap(), "{p} not visible through B");
    }
    assert!(a.open("/d/f0").unwrap_err().is_not_found());
    // Listing through A after another external recreate shows the new state.
    a.metadata("/d/f1").unwrap();
    b.remove_all("/d").unwrap();
    b.write("/d/new", b"n").unwrap();
    assert_eq!(names(&a, "/d"), ["new"]);
    // A non-create call under a stale parent retries with a fresh lookup.
    a.metadata("/d/new").unwrap();
    b.remove_all("/d").unwrap();
    b.write("/d/g", b"2").unwrap();
    assert_eq!(a.read("/d/g").unwrap(), b"2");
    b.remove_all("/d").unwrap();
    b.create_dir("/d").unwrap();
    assert!(a.remove_file("/d/g").unwrap_err().is_not_found());
}

#[test]
fn truncate_overwrite_with_shorter_content() {
    let (_m, dfs) = mount();
    dfs.write("/t", b"a long first version").unwrap();
    dfs.write("/t", b"short").unwrap();
    assert_eq!(dfs.read("/t").unwrap(), b"short");
    let f = dfs.create("/t").unwrap();
    assert_eq!(f.size().unwrap(), 0);
    f.write_all_at(b"xy", 0).unwrap();
    drop(f);
    assert_eq!(dfs.read("/t").unwrap(), b"xy");
    // Without truncate the tail stays.
    let f = dfs.open_with("/t", OpenOptions::new().write(true)).unwrap();
    f.write_all_at(b"z", 0).unwrap();
    drop(f);
    assert_eq!(dfs.read("/t").unwrap(), b"zy");
}

#[test]
fn file_paths_with_directory_syntax_are_rejected() {
    let (_m, dfs) = mount();
    dfs.write("/x", b"1").unwrap();
    for p in ["/x/", "/x//", "/d/x/.", "/d/x/.."] {
        assert!(
            matches!(dfs.write(p, b"1"), Err(Error::InvalidPath { .. })),
            "{p}"
        );
        assert!(matches!(dfs.open(p), Err(Error::InvalidPath { .. })), "{p}");
        assert!(
            matches!(dfs.remove_file(p), Err(Error::InvalidPath { .. })),
            "{p}"
        );
    }
    // Directory operations accept a trailing slash.
    dfs.create_dir_all("/dir/").unwrap();
    assert!(dfs.metadata("/dir/").unwrap().is_dir());
    dfs.remove_dir("/dir/").unwrap();
}

#[test]
fn create_parents_costs_nothing_when_the_parent_exists() {
    let (m, dfs) = mount();
    dfs.write("/p/a", b"1").unwrap();
    let mkdirs = m.calls("dfs_mkdir");
    let before = lookups(&m);
    dfs.write("/p/b", b"2").unwrap();
    assert_eq!(m.calls("dfs_mkdir"), mkdirs);
    // One for the directory and one for the file itself.
    assert_eq!(lookups(&m), before + 2);
}

#[test]
fn dir_cache_disabled_and_bounded() {
    let mem = Arc::new(MemDfs::new());
    let dfs = Dfs::connect_mock_with(
        mem.clone(),
        &ConnectOptions::new("p", "c").dir_cache_capacity(0),
    )
    .unwrap();
    dfs.write("/a/f", b"1").unwrap();
    let n = mem.open_objects();
    dfs.metadata("/a/f").unwrap();
    assert_eq!(mem.open_objects(), n, "no handle is kept without a cache");
    assert_eq!(n, 0);
    let dfs2 = Dfs::connect_mock_with(
        mem.clone(),
        &ConnectOptions::new("p", "c2").dir_cache_capacity(2),
    )
    .unwrap();
    for i in 0..5 {
        dfs2.write(&format!("/d{i}/f"), b"1").unwrap();
    }
    // Capacity 2: the cache was emptied when /d2 and /d4 were added, so it
    // holds only /d4.
    assert_eq!(mem.open_objects(), 1);
}

#[test]
fn close_waits_releases_and_rejects_later_use() {
    let (m, dfs) = mount();
    dfs.write("/f", b"data").unwrap();
    dfs.write("/dir/a", b"").unwrap();
    let file = dfs.open("/f").unwrap();
    let mut rd = dfs.read_dir("/dir").unwrap();
    assert!(m.open_objects() >= 2);
    assert_eq!(m.open_mounts(), 1);

    // A blocked operation makes close time out with Busy, mount untouched.
    let pause = m.pause_next("dfs_get_size");
    let f2 = dfs.open("/f").unwrap();
    let t = thread::spawn(move || f2.size());
    assert!(pause.wait_entered(Duration::from_secs(5)));
    match dfs.close(Duration::from_millis(100)) {
        Err(Error::Busy { in_flight, .. }) => assert_eq!(in_flight, 1),
        other => panic!("{other:?}"),
    }
    assert!(!dfs.is_closed());
    // Close waits for the running operation once it finishes.
    let d2 = dfs.clone();
    let closer = thread::spawn(move || d2.close(Duration::from_secs(10)));
    thread::sleep(Duration::from_millis(50));
    pause.release();
    assert_eq!(t.join().unwrap().unwrap(), 4);
    closer.join().unwrap().unwrap();

    assert!(dfs.is_closed());
    assert_eq!(m.open_objects(), 0, "close released every handle");
    assert_eq!(m.open_mounts(), 0);
    assert_eq!(m.open_container_handles(), 0);
    assert_eq!(m.open_pool_handles(), 0);
    let releases = m.calls("dfs_release");
    assert!(matches!(file.read_at(&mut [0u8; 1], 0), Err(Error::Closed)));
    assert!(matches!(rd.next(), Some(Err(Error::Closed))));
    assert!(matches!(dfs.metadata("/f"), Err(Error::Closed)));
    drop(file);
    drop(rd);
    assert_eq!(
        m.calls("dfs_release"),
        releases,
        "drops after close make no call"
    );
    dfs.close(Duration::from_secs(1)).unwrap(); // idempotent
                                                // A new connect makes a new mount.
    let again = Dfs::connect_mock(m.clone()).unwrap();
    assert_eq!(again.read("/f").unwrap(), b"data");
}

#[test]
fn close_refuses_new_operations_while_waiting() {
    let (m, dfs) = mount();
    dfs.write("/f", b"data").unwrap();
    let pause = m.pause_next("dfs_get_size");
    let f = dfs.open("/f").unwrap();
    let t = thread::spawn(move || f.size());
    assert!(pause.wait_entered(Duration::from_secs(5)));
    let d2 = dfs.clone();
    let closer = thread::spawn(move || d2.close(Duration::from_millis(400)));
    thread::sleep(Duration::from_millis(100));
    // close is waiting: new operations are refused.
    assert!(matches!(dfs.metadata("/f"), Err(Error::Closed)));
    assert!(matches!(dfs.open("/f"), Err(Error::Closed)));
    assert!(!dfs.is_closed());
    assert!(matches!(closer.join().unwrap(), Err(Error::Busy { .. })));
    // After Busy the mount accepts operations again.
    assert!(dfs.metadata("/f").unwrap().is_file());
    pause.release();
    assert_eq!(t.join().unwrap().unwrap(), 4);
    dfs.close(Duration::from_secs(5)).unwrap();
}

#[test]
fn close_races_file_drops() {
    for round in 0..20 {
        let (m, dfs) = mount();
        dfs.write("/f", b"x").unwrap();
        let files: Vec<daos::File> = (0..64).map(|_| dfs.open("/f").unwrap()).collect();
        let mut chunks: Vec<Vec<daos::File>> = Vec::new();
        let mut it = files.into_iter();
        for _ in 0..8 {
            chunks.push(it.by_ref().take(8).collect());
        }
        let hs: Vec<_> = chunks
            .into_iter()
            .enumerate()
            .map(|(i, chunk)| {
                thread::spawn(move || {
                    for (k, f) in chunk.into_iter().enumerate() {
                        if (i + k + round) % 3 == 0 {
                            let _ = f.close();
                        } else {
                            drop(f);
                        }
                    }
                })
            })
            .collect();
        dfs.close(Duration::from_secs(10)).unwrap();
        for h in hs {
            h.join().unwrap();
        }
        assert_eq!(m.open_objects(), 0, "round {round}");
        assert_eq!(
            m.calls("dfs_release") as usize,
            m.objects_created(),
            "every object released exactly once (round {round})"
        );
    }
}

#[test]
fn registry_rules() {
    let mem = Arc::new(MemDfs::new());
    let a = Dfs::connect_mock_with(mem.clone(), &ConnectOptions::new("pool", "c1")).unwrap();
    let b = Dfs::connect_mock_with(mem.clone(), &ConnectOptions::new("pool", "c1")).unwrap();
    assert_eq!(mem.calls("dfs_mount"), 1, "same key shares the mount");
    assert_eq!(mem.open_pool_handles(), 1);
    assert_eq!(mem.open_container_handles(), 1);
    a.write("/x", b"1").unwrap();
    assert_eq!(b.read("/x").unwrap(), b"1");
    // Another system is rejected.
    let e = Dfs::connect_mock_with(
        mem.clone(),
        &ConnectOptions::new("pool", "c2").sys_name("other"),
    )
    .unwrap_err();
    assert!(matches!(e, Error::Conflict { what: "system", .. }), "{e}");
    // Another container of the same pool and mode shares the pool handle.
    let c2 = Dfs::connect_mock_with(mem.clone(), &ConnectOptions::new("pool", "c2")).unwrap();
    assert_eq!(mem.open_pool_handles(), 1);
    assert_eq!(mem.open_container_handles(), 2);
    // The other access mode on the same pool and container: separate handles.
    let ro = Dfs::connect_mock_with(
        mem.clone(),
        &ConnectOptions::new("pool", "c1").read_only(true),
    )
    .unwrap();
    assert!(ro.is_read_only());
    assert!(!a.is_read_only());
    assert_eq!(mem.open_pool_handles(), 2);
    assert_eq!(mem.open_container_handles(), 3);
    assert_eq!(mem.open_mounts(), 3);
    assert_eq!(ro.read("/x").unwrap(), b"1");
    assert!(ro.write("/y", b"1").unwrap_err().is_permission_denied());
    // No system name and the DAOS default name are the same system.
    Dfs::connect_mock_with(
        mem.clone(),
        &ConnectOptions::new("pool", "c3").sys_name("daos_server"),
    )
    .unwrap();
    // Closing one mount closes its container; the pool stays for c2.
    a.close(Duration::from_secs(1)).unwrap();
    assert!(b.is_closed());
    assert_eq!(mem.open_container_handles(), 2);
    assert_eq!(mem.open_pool_handles(), 2);
    drop((a, b, c2, ro));
    assert_eq!(mem.open_container_handles(), 0);
    assert_eq!(mem.open_pool_handles(), 0);
    // The system rule persists after close.
    let e = Dfs::connect_mock_with(
        mem.clone(),
        &ConnectOptions::new("pool", "c1").sys_name("x"),
    )
    .unwrap_err();
    assert!(matches!(e, Error::Conflict { what: "system", .. }));
    // Bad options.
    assert!(matches!(
        Dfs::connect_mock_with(mem.clone(), &ConnectOptions::new("", "c")),
        Err(Error::InvalidArgument(_))
    ));
}

#[test]
fn connect_errors_close_what_was_opened() {
    let mem = Arc::new(MemDfs::new());
    let e = Dfs::connect_mock_with(mem.clone(), &ConnectOptions::new("missing", "c")).unwrap_err();
    assert!(
        matches!(
            e,
            Error::Daos {
                op: "daos_pool_connect",
                ..
            }
        ),
        "{e}"
    );
    assert!(e.is_not_found());
    let e = Dfs::connect_mock_with(mem.clone(), &ConnectOptions::new("p", "missing")).unwrap_err();
    assert!(
        matches!(
            e,
            Error::Daos {
                op: "daos_cont_open",
                ..
            }
        ),
        "{e}"
    );
    assert!(e.is_not_found());
    assert_eq!(e.kind(), std::io::ErrorKind::NotFound);
    let e = Dfs::connect_mock_with(mem.clone(), &ConnectOptions::new("p", "plain")).unwrap_err();
    assert!(
        matches!(
            e,
            Error::Dfs {
                op: "dfs_mount",
                errno: libc::EINVAL,
                ..
            }
        ),
        "{e}"
    );
    assert_eq!(mem.open_pool_handles(), 0);
    assert_eq!(mem.open_container_handles(), 0);
    assert_eq!(mem.calls("daos_cont_close"), 1);
    assert_eq!(mem.calls("daos_pool_disconnect"), 2);
}

#[test]
fn mount_retries_enoent() {
    let mem = Arc::new(MemDfs::new());
    mem.fail_nth("dfs_mount", 0, libc::ENOENT, 2);
    let dfs = Dfs::connect_mock(mem.clone()).unwrap();
    assert_eq!(mem.calls("dfs_mount"), 3);
    dfs.close(Duration::from_secs(1)).unwrap();
    mem.fail_nth("dfs_mount", 0, libc::ENOENT, 50);
    let e = Dfs::connect_mock(mem.clone()).unwrap_err();
    assert_eq!(e.raw_os_error(), Some(libc::ENOENT));
    assert_eq!(mem.calls("dfs_mount"), 3 + 7);
    assert_eq!(mem.open_pool_handles(), 0);
    mem.clear_faults();
}

#[test]
fn close_reports_container_close_errors() {
    let mem = Arc::new(MemDfs::new());
    let dfs = Dfs::connect_mock(mem.clone()).unwrap();
    mem.fail_next("daos_cont_close", -1012);
    let e = dfs.close(Duration::from_secs(1)).unwrap_err();
    assert!(
        matches!(
            e,
            Error::Daos {
                op: "daos_cont_close",
                ..
            }
        ),
        "{e}"
    );
    assert_eq!(e.der(), Some(daos::DerCode::BUSY));
    assert!(dfs.is_closed());
    assert_eq!(mem.open_mounts(), 0);
}

#[test]
fn last_drop_disconnects_and_releases() {
    let mem = Arc::new(MemDfs::new());
    {
        let dfs = Dfs::connect_mock(mem.clone()).unwrap();
        dfs.write("/a/b/c", b"1").unwrap();
        let _f = dfs.open("/a/b/c").unwrap();
        let _rd = dfs.read_dir("/a").unwrap();
        assert!(mem.open_objects() > 0);
    }
    assert_eq!(mem.open_objects(), 0);
    assert_eq!(mem.open_mounts(), 0);
    assert_eq!(mem.open_container_handles(), 0);
    assert_eq!(mem.open_pool_handles(), 0);
    assert_eq!(mem.calls("dfs_umount"), 1);
    assert_eq!(mem.calls("daos_cont_close"), 1);
    assert_eq!(mem.calls("daos_pool_disconnect"), 1);
    // Init happened once, never a fini (the backend has none).
    assert_eq!(mem.calls("daos_init"), 1);
    assert_eq!(mem.calls("dfs_init"), 1);
}

#[test]
fn latency_delays_calls() {
    let (mem, dfs) = mount();
    let f = dfs.create("/f").unwrap();
    f.write_all_at(b"0123456789", 0).unwrap();
    mem.latency("dfs_read", Duration::from_millis(30));
    let start = std::time::Instant::now();
    let mut buf = [0u8; 4];
    for _ in 0..3 {
        f.read_at(&mut buf, 0).unwrap();
    }
    assert!(start.elapsed() >= Duration::from_millis(90));
    mem.latency("dfs_read", Duration::ZERO);
}

#[test]
fn capacity_refuses_writes_that_do_not_fit() {
    use daos::ErrorClass;
    let (mem, dfs) = mount();
    let no_space = |r: Result<(), Error>| {
        let e = r.unwrap_err();
        assert_eq!(errno(&e), Some(libc::ENOSPC), "{e}");
        assert_eq!(e.class(), ErrorClass::NoSpace, "{e}");
    };
    mem.capacity(Some(100));
    let first = dfs.create("/first").unwrap();
    first.write_all_at(&[1u8; 60], 0).unwrap();
    // A second file that does not fit stays empty.
    let second = dfs.create("/second").unwrap();
    no_space(second.write_all_at(&[2u8; 50], 0));
    assert_eq!(second.size().unwrap(), 0);
    // An overwrite inside the size costs nothing; growth beyond the limit
    // is refused and changes nothing.
    first.write_all_at(&[3u8; 60], 0).unwrap();
    no_space(first.set_len(101));
    assert_eq!(first.size().unwrap(), 60);
    first.set_len(100).unwrap();
    first.set_len(60).unwrap();
    // The bytes of a removed file come back at once, also while a handle
    // is open on it.
    dfs.remove_file("/first").unwrap();
    second.write_all_at(&[2u8; 50], 0).unwrap();
    drop(first);
    // One figure for the backend: a mount of another container shows the
    // same tree and is held to the same limit.
    let other = Dfs::connect_mock_with(mem.clone(), &ConnectOptions::new("mock", "other")).unwrap();
    let third = other.create("/third").unwrap();
    no_space(third.write_all_at(&[4u8; 60], 0));
    third.write_all_at(&[4u8; 50], 0).unwrap();
    no_space(third.write_all_at(&[4u8; 1], 50));
    drop(third);
    // Destroying that container gives nothing back.
    other.close(Duration::from_secs(5)).unwrap();
    drop(other);
    let pool =
        daos::Pool::connect_mock(mem.clone(), &daos::pool::PoolOptions::new("mock")).unwrap();
    pool.destroy_container("other", true).unwrap();
    no_space(second.write_all_at(&[2u8; 51], 0));
    second.write_all_at(&[5u8; 50], 0).unwrap();
    // A limit below what is stored refuses growth and nothing else.
    mem.capacity(Some(10));
    second.write_all_at(&[6u8; 50], 0).unwrap();
    no_space(second.write_all_at(&[6u8; 1], 50));
    second.set_len(20).unwrap();
    mem.capacity(None);
    second.write_all_at(&[7u8; 500], 0).unwrap();
}

#[test]
fn byte_counters_of_the_backend() {
    use daos::cont::ContainerOptions;
    use daos::obj::{ClassHints, ObjectClass, ObjectType, OpenMode};
    let (mem, dfs) = mount();
    assert_eq!((mem.bytes_read(), mem.bytes_written()), (0, 0));
    let f = dfs.create("/f").unwrap();
    f.write_all_at(&[1u8; 10], 0).unwrap();
    let mut buf = [0u8; 16];
    // A read at the end of the file counts what it returned.
    assert_eq!(f.read_at(&mut buf, 6).unwrap(), 4);
    assert_eq!((mem.bytes_read(), mem.bytes_written()), (4, 10));
    let c =
        daos::Container::open_mock(mem.clone(), &ContainerOptions::new("mock", "objs")).unwrap();
    let ids = c.oid_allocator();
    let new = |t| ids.next(t, ObjectClass::S1, ClassHints::default()).unwrap();
    let a = c.array_create(new(ObjectType::Array), 4, 64).unwrap();
    a.write_at(None, 0, &[2u8; 12]).unwrap();
    let mut cells = [0u8; 12];
    a.read_at(None, 0, &mut cells).unwrap();
    assert_eq!((mem.bytes_read(), mem.bytes_written()), (16, 22));
    let o = c
        .object(new(ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    o.put_single(None, b"d", b"a", &[3u8; 7]).unwrap();
    o.write_records(None, b"d", b"r", 2, 0, &[4u8; 6]).unwrap();
    assert_eq!(
        o.get_single_vec(None, b"d", b"a").unwrap().unwrap().len(),
        7
    );
    let mut recs = [0u8; 6];
    o.read_records(None, b"d", b"r", 2, 0, &mut recs).unwrap();
    assert_eq!(mem.bytes_written(), 22 + 13);
    let kv = c
        .kv(new(ObjectType::KvHashed), OpenMode::ReadWrite)
        .unwrap();
    kv.put(None, "k", &[5u8; 9]).unwrap();
    assert_eq!(kv.get(None, "k").unwrap().unwrap().len(), 9);
    assert_eq!(mem.bytes_written(), 22 + 13 + 9);
    // A size probe copies nothing: what was returned, once.
    assert_eq!(mem.bytes_read(), 16 + 13 + 9);
    // A fetch that fails at its second akey has copied the first value.
    let (mut first, mut second) = ([0u8; 7], [0u8; 7]);
    let r = o
        .fetch(b"d")
        .single(b"a", &mut first)
        .single(b"missing", &mut second)
        .cond(daos::obj::Cond::AKEY_FETCH)
        .execute();
    assert!(matches!(&r, Err(e) if e.is_not_found()), "{r:?}");
    assert_eq!(first, [3u8; 7]);
    assert_eq!(mem.bytes_read(), 16 + 13 + 9 + 7);
}

#[test]
fn read_fails_after_part_of_the_data() {
    use daos::cont::ContainerOptions;
    use daos::obj::{ClassHints, ObjectClass, ObjectType};
    let (mem, dfs) = mount();
    let f = dfs.create("/f").unwrap();
    f.write_all_at(b"0123456789", 0).unwrap();
    let before = (mem.stats().io.file_read, mem.bytes_read());
    mem.fail_after_partial("dfs_read", 3, libc::EIO);
    let mut buf = [0u8; 8];
    let e = f.read_at(&mut buf, 0).unwrap_err();
    assert!(
        matches!(
            e,
            Error::Dfs {
                op: "dfs_read",
                errno: libc::EIO,
                ..
            }
        ),
        "{e}"
    );
    let after = mem.stats().io.file_read;
    assert_eq!(after.errors, before.0.errors + 1);
    assert_eq!(after.bytes_ok, before.0.bytes_ok);
    assert_eq!(mem.bytes_read(), before.1 + 3);
    // One shot.
    assert_eq!(f.read_at(&mut buf, 0).unwrap(), 8);

    let c =
        daos::Container::open_mock(mem.clone(), &ContainerOptions::new("mock", "objs")).unwrap();
    let oid = c
        .oid_allocator()
        .next(ObjectType::Array, ObjectClass::S1, ClassHints::default())
        .unwrap();
    let a = c.array_create(oid, 1, 64).unwrap();
    a.write_at(None, 0, b"abcdefgh").unwrap();
    let before = (mem.stats().io.array_read, mem.bytes_read());
    mem.fail_after_partial("daos_array_read", 3, -2001);
    let e = a.read_at(None, 0, &mut buf).unwrap_err();
    assert!(
        matches!(&e, Error::Daos { op: "daos_array_read", code, .. } if code.value() == 2001),
        "{e}"
    );
    let after = mem.stats().io.array_read;
    assert_eq!(after.errors, before.0.errors + 1);
    assert_eq!(after.bytes_ok, before.0.bytes_ok);
    assert_eq!(mem.bytes_read(), before.1 + 3);
    a.read_at(None, 0, &mut buf).unwrap();
    assert_eq!(&buf, b"abcdefgh");
}

#[test]
fn write_fails_after_part_of_the_data() {
    use daos::cont::ContainerOptions;
    use daos::obj::{ClassHints, ObjectClass, ObjectType};
    let (mem, dfs) = mount();
    let f = dfs.create("/f").unwrap();
    f.write_all_at(b"AAAAAAAA", 0).unwrap();
    let before = mem.stats().io.file_write;
    mem.fail_after_partial("dfs_write", 3, libc::EIO);
    let e = f.write_all_at(b"BBBBBB", 0).unwrap_err();
    assert_eq!(errno(&e), Some(libc::EIO));
    assert_eq!(dfs.read("/f").unwrap(), b"BBBAAAAA");
    let after = mem.stats().io.file_write;
    assert_eq!(after.errors, before.errors + 1);
    assert_eq!(after.bytes_ok, before.bytes_ok);
    // An empty file grows by what arrived.
    let g = dfs.create("/g").unwrap();
    mem.fail_after_partial("dfs_write", 3, libc::EIO);
    assert!(g.write_all_at(b"BBBBBB", 0).is_err());
    assert_eq!(g.size().unwrap(), 3);
    // Nothing arrives: the file stays as it was, and the injected error
    // comes back even where growing would not fit.
    let h = dfs.create("/h").unwrap();
    mem.capacity(Some(0));
    mem.fail_after_partial("dfs_write", 0, libc::EIO);
    let e = h.write_all_at(b"BB", 8).unwrap_err();
    assert_eq!(errno(&e), Some(libc::EIO));
    assert_eq!(h.size().unwrap(), 0);
    mem.capacity(None);

    // An array of cells of four bytes: two cells asked for, three bytes
    // arrive.
    let c =
        daos::Container::open_mock(mem.clone(), &ContainerOptions::new("mock", "objs")).unwrap();
    let oid = c
        .oid_allocator()
        .next(ObjectType::Array, ObjectClass::S1, ClassHints::default())
        .unwrap();
    let a = c.array_create(oid, 4, 64).unwrap();
    mem.fail_after_partial("daos_array_write", 3, -2001);
    assert!(a.write_at(None, 0, b"abcdefgh").is_err());
    assert_eq!(a.size(None).unwrap(), 1);
    let mut cell = [0xEEu8; 4];
    a.read_at(None, 0, &mut cell).unwrap();
    assert_eq!(&cell, b"abc\0");
    a.write_at(None, 0, b"wxyz").unwrap();
    mem.fail_after_partial("daos_array_write", 3, -2001);
    assert!(a.write_at(None, 0, b"abcdefgh").is_err());
    assert_eq!(a.size(None).unwrap(), 1);
    a.read_at(None, 0, &mut cell).unwrap();
    assert_eq!(&cell, b"abcz");
    let io = mem.stats().io.array_write;
    assert_eq!((io.calls, io.errors), (3, 2));
}

#[test]
#[should_panic(expected = "dfs_read, dfs_write, daos_array_read or")]
fn partial_failure_needs_a_data_call() {
    let (mem, _dfs) = mount();
    mem.fail_after_partial("dfs_open", 3, libc::EIO);
}

#[test]
fn read_only_mount_rejects_writes() {
    let mem = Arc::new(MemDfs::new());
    let rw = Dfs::connect_mock_with(mem.clone(), &ConnectOptions::new("rw", "c")).unwrap();
    rw.write("/f", b"1").unwrap();
    let ro = Dfs::connect_mock_with(mem.clone(), &ConnectOptions::new("ro", "c").read_only(true))
        .unwrap();
    assert_eq!(ro.read("/f").unwrap(), b"1");
    assert!(ro.write("/g", b"1").unwrap_err().is_permission_denied());
    assert!(ro.create_dir("/d").unwrap_err().is_permission_denied());
    assert!(ro.remove_file("/f").unwrap_err().is_permission_denied());
    let f = ro.open("/f").unwrap();
    assert!(f.write_all_at(b"x", 0).unwrap_err().is_permission_denied());
}

#[test]
fn errors_convert_to_io_errors() {
    let (_m, dfs) = mount();
    let e: std::io::Error = dfs.open("/nope").unwrap_err().into();
    assert_eq!(e.raw_os_error(), Some(libc::ENOENT));
    let e = dfs.open("/nope").unwrap_err();
    assert_eq!(
        e.to_string(),
        "dfs_open(\"/nope\") failed: ENOENT (2): No such file or directory"
    );
}

#[test]
fn send_sync_and_threads() {
    fn assert_send_sync<T: Send + Sync>() {}
    fn assert_send<T: Send>() {}
    assert_send_sync::<Dfs>();
    assert_send_sync::<daos::File>();
    assert_send::<daos::Writer>();
    assert_send::<daos::ReadDir>();
    assert_send_sync::<Error>();

    let (_m, dfs) = mount();
    let data: Vec<u8> = (0..1u32 << 16).map(|i| (i * 7) as u8).collect();
    dfs.write("/shared", &data).unwrap();
    let file = Arc::new(dfs.open("/shared").unwrap());
    let (tx, rx) = mpsc::channel();
    let mut hs = Vec::new();
    for t in 0..16usize {
        let file = file.clone();
        let dfs = dfs.clone();
        let data = data.clone();
        let tx = tx.clone();
        hs.push(thread::spawn(move || {
            let mut buf = vec![0u8; 4096];
            for k in 0..16usize {
                let off = ((t + k) % 16) * 4096;
                file.read_exact_at(&mut buf, off as u64).unwrap();
                assert_eq!(&buf[..], &data[off..off + 4096]);
            }
            let own = format!("/own/{t}");
            dfs.write(&own, &buf).unwrap();
            assert_eq!(dfs.read(&own).unwrap(), buf);
            tx.send(()).unwrap();
        }));
    }
    drop(tx);
    for h in hs {
        h.join().unwrap();
    }
    assert_eq!(rx.iter().count(), 16);
    assert_eq!(names(&dfs, "/own").len(), 16);
}

/// The longest accepted normalised path is `MAX_PATH - 1` = 4095 bytes,
/// counting the leading slash; 4096 bytes is refused before any call.
#[test]
fn path_limits_at_4095_and_4096_bytes() {
    let (m, dfs) = mount();
    let at = common::path_of_len("", daos::path::MAX_PATH - 1);
    assert_eq!(at.len(), 4095);
    dfs.write(&at, b"edge").unwrap();
    assert_eq!(dfs.read(&at).unwrap(), b"edge");
    assert!(dfs.metadata(&at).unwrap().is_file());
    let over = common::path_of_len("", daos::path::MAX_PATH);
    assert_eq!(over.len(), 4096);
    let ops = [
        "dfs_lookup",
        "dfs_lookup_rel",
        "dfs_open",
        "dfs_mkdir",
        "dfs_stat",
        "dfs_remove",
    ];
    let before: Vec<u64> = ops.iter().map(|o| m.calls(o)).collect();
    assert!(matches!(
        dfs.write(&over, b"x"),
        Err(Error::InvalidPath { .. })
    ));
    assert!(matches!(
        dfs.metadata(&over),
        Err(Error::InvalidPath { .. })
    ));
    assert!(matches!(
        dfs.create_dir_all(&over),
        Err(Error::InvalidPath { .. })
    ));
    let after: Vec<u64> = ops.iter().map(|o| m.calls(o)).collect();
    assert_eq!(before, after, "a refused path makes no backend call");
    dfs.remove_file(&at).unwrap();
}

// -- error classes ------------------------------------------------------------------

/// The injected errno came back from the named operation.
fn injected(e: &Error, op: &str, errno: i32) {
    match e {
        Error::Dfs { op: got, .. } => assert_eq!(*got, op, "{e}"),
        other => panic!("expected a DFS error from {op}: {other:?}"),
    }
    assert_eq!(e.raw_os_error(), Some(errno), "{e}");
}

#[test]
fn error_classes_from_dfs_errnos() {
    use daos::ErrorClass;
    let (m, dfs) = mount();
    dfs.write("/f", b"payload").unwrap();
    dfs.write("/gone", b"").unwrap();
    let file = dfs.open("/f").unwrap();
    type Action<'a> = Box<dyn Fn() -> daos::Result<()> + 'a>;
    let actions: Vec<(&str, Action)> = vec![
        ("dfs_open", Box::new(|| dfs.open("/f").map(drop))),
        (
            "dfs_read",
            Box::new(|| file.read_at(&mut [0u8; 4], 0).map(drop)),
        ),
        ("dfs_write", Box::new(|| dfs.write("/w", b"data"))),
        ("dfs_mkdir", Box::new(|| dfs.create_dir("/d"))),
        ("dfs_remove", Box::new(|| dfs.remove_file("/gone"))),
    ];
    let cases = [
        (libc::ENOENT, ErrorClass::NotFound),
        (libc::ENOSPC, ErrorClass::NoSpace),
        (libc::ETIMEDOUT, ErrorClass::TimedOut),
        (libc::EINVAL, ErrorClass::InvalidInput),
        (libc::EIO, ErrorClass::Other),
        (libc::EAGAIN, ErrorClass::TryAgain),
        (libc::EINPROGRESS, ErrorClass::TryAgain),
        (libc::EBUSY, ErrorClass::Busy),
    ];
    for (op, act) in &actions {
        for (errno, class) in cases {
            if (*op, errno) == ("dfs_remove", libc::ENOENT) {
                continue; // the entry is still there: Error::Unsupported
            }
            m.fail_next(op, errno);
            let e = act().unwrap_err();
            injected(&e, op, errno);
            assert_eq!(e.class(), class, "{e}");
            assert_eq!(e.scope(), daos::ErrorScope::Entry, "{e}");
            assert_eq!(e.missing_resource(), None, "{e}");
            assert_eq!(e.is_no_space(), class == ErrorClass::NoSpace, "{e}");
            assert_eq!(e.is_timed_out(), class == ErrorClass::TimedOut, "{e}");
            assert_eq!(e.is_busy(), class == ErrorClass::Busy, "{e}");
            assert_eq!(e.may_be_stale_handle(), errno == libc::EINVAL, "{e}");
            let transient = matches!(
                class,
                ErrorClass::TimedOut | ErrorClass::TryAgain | ErrorClass::Busy
            );
            assert_eq!(e.is_transient(), transient, "{e}");
        }
    }
    m.clear_faults();
    // Not injected: the backend's own answers.
    let e = dfs.open("/missing").unwrap_err();
    assert_eq!(e.class(), ErrorClass::NotFound, "{e}");
    assert_eq!(e.scope(), daos::ErrorScope::Entry, "{e}");
    let e = dfs.create_dir("/f").unwrap_err();
    assert_eq!(e.class(), ErrorClass::AlreadyExists, "{e}");
    dfs.create_dir("/twice").unwrap();
    let e = dfs.create_dir("/twice").unwrap_err();
    assert_eq!(e.class(), ErrorClass::AlreadyExists, "{e}");
    assert!(!e.is_transient());
}

#[test]
fn error_scope_of_connect_steps() {
    use daos::{ErrorClass, ErrorScope};
    let fresh = Arc::new(MemDfs::new());
    // The default request answers EPERM with one more call that adds the
    // balanced flag: both calls fail here.
    fresh.fail_nth("dfs_mount", 0, libc::EPERM, 2);
    let e = Dfs::connect_mock(fresh.clone()).unwrap_err();
    injected(&e, "dfs_mount", libc::EPERM);
    assert_eq!(e.class(), ErrorClass::PermissionDenied);
    assert_eq!(e.scope(), ErrorScope::Mount);
    // The injection names the symbol the backend calls; the error names the
    // public operation.
    for (inject, public, rc, scope) in [
        (
            "daos_pool_connect2",
            "daos_pool_connect",
            -1005,
            ErrorScope::Pool,
        ),
        (
            "daos_cont_open2",
            "daos_cont_open",
            -1005,
            ErrorScope::Container,
        ),
    ] {
        let fresh = Arc::new(MemDfs::new());
        fresh.fail_next(inject, rc);
        let e = Dfs::connect_mock(fresh.clone()).unwrap_err();
        match &e {
            Error::Daos { op, .. } => assert_eq!(*op, public, "{e}"),
            other => panic!("{other}"),
        }
        assert_eq!(e.der(), Some(daos::DerCode::from_rc(rc)), "{e}");
        assert_eq!(e.scope(), scope, "{e}");
        assert_eq!(e.class(), ErrorClass::NotFound, "{e}");
    }
    let (_m, dfs) = mount();
    let over = common::path_of_len("", daos::path::MAX_PATH);
    let e = dfs.metadata(&over).unwrap_err();
    assert!(matches!(e, Error::InvalidPath { .. }), "{e}");
    assert_eq!(e.class(), ErrorClass::InvalidInput);
    assert_eq!(e.scope(), ErrorScope::Local);
    dfs.close(Duration::from_secs(1)).unwrap();
    let e = dfs.read("/f").unwrap_err();
    assert!(matches!(e, Error::Closed), "{e}");
    assert_eq!(e.class(), ErrorClass::Closed);
    assert_eq!(e.scope(), ErrorScope::Local);
}

#[test]
fn init_state_is_untouched_by_mock_backends() {
    let (_m, dfs) = mount();
    dfs.write("/state", b"x").unwrap();
    assert_eq!(dfs.read("/state").unwrap(), b"x");
    assert!(matches!(
        daos::init_state(),
        daos::InitState::NotInitialized
    ));
}

/// Two mounts of one in-memory container: the default one, which runs
/// without a distributed transaction, and one that asks for it.
fn mounts_with_and_without_dtx() -> (Arc<MemDfs>, Dfs, Dfs) {
    use daos::{Consistency, EffectiveConsistency};
    let mem = Arc::new(MemDfs::new());
    let options = ConnectOptions::new("mock", "mock");
    let plain = Dfs::connect_mock_with(mem.clone(), &options).unwrap();
    let dtx =
        Dfs::connect_mock_with(mem.clone(), &options.consistency(Consistency::Balanced)).unwrap();
    assert_eq!(plain.effective_consistency(), EffectiveConsistency::NoDtx);
    assert_eq!(dtx.effective_consistency(), EffectiveConsistency::Dtx);
    (mem, plain, dtx)
}

#[test]
fn rename_moves_and_replaces() {
    let (mem, plain, dtx) = mounts_with_and_without_dtx();
    // A file to a fresh name needs no transaction.
    plain.write("/a/one", b"one").unwrap();
    plain.rename("/a/one", "/a/uno").unwrap();
    assert_eq!(plain.read("/a/uno").unwrap(), b"one");
    assert!(!plain.exists("/a/one").unwrap());
    // Across parents whose paths share a prefix.
    plain.create_dir_all("/a/b").unwrap();
    plain.create_dir("/ab").unwrap();
    plain.rename("/a/uno", "/ab/uno").unwrap();
    plain.rename("/ab/uno", "/a/b/uno").unwrap();
    assert_eq!(names(&plain, "/a"), ["b"]);
    assert_eq!(names(&plain, "/ab"), Vec::<String>::new());
    assert_eq!(plain.read("/a/b/uno").unwrap(), b"one");
    assert_eq!(mem.calls("dfs_move"), 3);

    // A replace, with a reader on the destination and one on the source
    // opened before it.
    dtx.write("/src", b"new content").unwrap();
    dtx.write("/dst", b"old").unwrap();
    let on_dst = dtx.open("/dst").unwrap();
    let on_src = dtx.open("/src").unwrap();
    let mut buf = [0u8; 16];
    assert_eq!(on_dst.read_at(&mut buf, 0).unwrap(), 3);
    assert!(matches!(
        plain.rename("/src", "/dst"),
        Err(Error::Unsupported { .. })
    ));
    assert_eq!(plain.read("/dst").unwrap(), b"old");
    dtx.rename("/src", "/dst").unwrap();
    // The old destination was emptied under its reader.
    assert_eq!(on_dst.read_at(&mut buf, 0).unwrap(), 0);
    assert_eq!(on_dst.size().unwrap(), 0);
    // A new open sees the new content; the source name is gone.
    assert_eq!(dtx.read("/dst").unwrap(), b"new content");
    assert!(!dtx.exists("/src").unwrap());
    // The reader of the source keeps its object, but not its entry.
    assert_eq!(on_src.read_at(&mut buf, 0).unwrap(), 11);
    assert_eq!(&buf[..11], b"new content");
    assert_eq!(on_src.size().unwrap(), 11);
    assert_eq!(on_src.path(), "/src");
    assert_eq!(
        errno(&on_src.metadata().unwrap_err()),
        Some(libc::ENOENT),
        "the entry is asked for by its old directory and name"
    );
    dtx.write("/src", b"another").unwrap();
    assert_eq!(errno(&on_src.metadata().unwrap_err()), Some(libc::ENOENT));
    on_src.close().unwrap();
    on_dst.close().unwrap();

    // Directories: to a fresh name, over an empty directory, and not over
    // one with entries.
    dtx.write("/d1/in/f", b"deep").unwrap();
    dtx.rename_dir("/d1", "/d2").unwrap();
    assert_eq!(dtx.read("/d2/in/f").unwrap(), b"deep");
    assert!(!dtx.exists("/d1").unwrap());
    dtx.create_dir("/empty").unwrap();
    dtx.rename_dir("/d2", "/empty").unwrap();
    assert_eq!(dtx.read("/empty/in/f").unwrap(), b"deep");
    assert!(!dtx.exists("/d2").unwrap());
    dtx.create_dir("/full").unwrap();
    dtx.write("/full/x", b"x").unwrap();
    dtx.create_dir("/mover").unwrap();
    let e = dtx.rename_dir("/mover", "/full").unwrap_err();
    assert!(
        matches!(
            e,
            Error::Dfs {
                op: "dfs_move",
                errno: libc::ENOTEMPTY,
                ..
            }
        ),
        "{e}"
    );
    assert_eq!(dtx.read("/full/x").unwrap(), b"x");
    assert!(dtx.exists("/mover").unwrap());
    // Without a transaction no directory moves at all.
    assert!(matches!(
        plain.rename_dir("/mover", "/elsewhere"),
        Err(Error::Unsupported { .. })
    ));
    assert!(plain.exists("/mover").unwrap());
}

#[test]
fn read_dir_plus_pairs_names_with_metadata() {
    use daos::FileType;
    let (m, dfs) = mount();
    dfs.create_dir("/empty").unwrap();
    assert_eq!(dfs.read_dir_plus("/empty").unwrap().count(), 0);
    // 300 entries: files of different sizes and modes, and directories.
    dfs.create_dir("/big").unwrap();
    for i in 0..300usize {
        let path = format!("/big/e{i:03}");
        if i % 7 == 0 {
            dfs.create_dir(&path).unwrap();
            continue;
        }
        let mode = [0o644, 0o600, 0o640, 0o755][i % 4];
        let f = dfs
            .open_with(
                &path,
                OpenOptions::new().write(true).create_new(true).mode(mode),
            )
            .unwrap();
        f.write_all_at(&vec![b'x'; i * 3], 0).unwrap();
        f.close().unwrap();
    }
    let calls = m.calls("dfs_readdirplus");
    let mut listed: Vec<(String, FileType, u64, u32)> = dfs
        .read_dir_plus("/big")
        .unwrap()
        .map(|e| {
            let (entry, md) = e.unwrap();
            (entry.path(), md.file_type(), md.len(), md.mode())
        })
        .collect();
    // Three batches of 128: the last one ends the listing.
    assert_eq!(m.calls("dfs_readdirplus"), calls + 3);
    assert_eq!(listed.len(), 300);
    listed.sort_by(|a, b| a.0.cmp(&b.0));
    let stats = m.calls("dfs_stat");
    for (i, (path, kind, len, mode)) in listed.iter().enumerate() {
        assert_eq!(path, &format!("/big/e{i:03}"));
        let md = dfs.metadata(path).unwrap();
        assert_eq!(
            (md.file_type(), md.len(), md.mode()),
            (*kind, *len, *mode),
            "{path}"
        );
        if i % 7 == 0 {
            assert_eq!(*kind, FileType::Dir, "{path}");
        } else {
            assert_eq!((*kind, *len), (FileType::File, (i * 3) as u64), "{path}");
            assert_eq!(mode & 0o7777, [0o644, 0o600, 0o640, 0o755][i % 4], "{path}");
        }
    }
    assert_eq!(
        m.calls("dfs_stat"),
        stats + 300,
        "the listing made no stat call"
    );
    // The root, and a path that is not a directory.
    let root: Vec<String> = dfs
        .read_dir_plus("/")
        .unwrap()
        .map(|e| e.unwrap().0.path())
        .collect();
    assert_eq!(root, ["/big", "/empty"]);
    assert_eq!(
        errno(&dfs.read_dir_plus("/big/e001").unwrap_err()),
        Some(libc::ENOTDIR)
    );
    assert!(dfs.read_dir_plus("/missing").unwrap_err().is_not_found());
}

#[test]
fn layout_of_files_and_directories() {
    use daos::ObjectClass;
    let (m, dfs) = mount();
    dfs.create_dir_all("/d/sub").unwrap();
    let f = dfs
        .open_with(
            "/d/f",
            OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .object_class(ObjectClass::RP_2G1.id())
                .chunk_size(8192),
        )
        .unwrap();
    f.write_all_at(b"content", 0).unwrap();
    // The handle and the path agree, and the handle asks no server.
    let by_handle = f.layout().unwrap();
    let by_path = dfs.layout("/d/f").unwrap();
    assert_eq!(by_handle, by_path);
    assert_eq!(by_path.object_class, ObjectClass::RP_2G1);
    assert_eq!(by_path.chunk_size, 8192);
    assert_eq!(by_path.object_id.class(), ObjectClass::RP_2G1);
    assert_eq!(by_path.object_id.groups(), 1);
    assert_eq!(by_path.object_id.shards_per_group(), Some(2));
    // A file has no defaults for new entries.
    assert_eq!(by_path.dir_default_class, None);
    assert_eq!(by_path.file_default_class, None);
    // A file made without a class reports the groups it got.
    dfs.write("/d/plain", b"x").unwrap();
    let plain = dfs.layout("/d/plain").unwrap();
    assert_ne!(plain.object_class, ObjectClass::SX);
    assert_eq!(
        plain.object_class.redundancy(),
        ObjectClass::SX.redundancy()
    );
    let geometry = plain.object_id.geometry().unwrap();
    assert_eq!(geometry.groups, plain.object_id.groups());
    assert!(geometry.groups > 1);
    assert_eq!(geometry.shards_per_group, 1);
    assert_eq!(plain.chunk_size, 1 << 20);
    assert_ne!(plain.object_id, by_path.object_id);
    // A directory and the root have them.
    for dir in ["/d", "/d/sub", "/"] {
        let l = dfs.layout(dir).unwrap();
        assert_eq!(l.dir_default_class, Some(ObjectClass::S1), "{dir}");
        assert_eq!(l.file_default_class, Some(ObjectClass::SX), "{dir}");
        assert_eq!(l.object_class, ObjectClass::S1, "{dir}");
        assert_eq!(l.chunk_size, 1 << 20, "{dir}");
    }
    assert_ne!(
        dfs.layout("/d").unwrap().object_id,
        dfs.layout("/d/sub").unwrap().object_id
    );
    // The layout stays with the object after a move, and is gone with the
    // name.
    dfs.rename("/d/f", "/d/sub/g").unwrap();
    assert_eq!(dfs.layout("/d/sub/g").unwrap(), by_path);
    assert_eq!(f.layout().unwrap(), by_path);
    assert!(dfs.layout("/d/f").unwrap_err().is_not_found());
    assert_eq!(errno(&dfs.layout("/d/f").unwrap_err()), Some(libc::ENOENT));
    f.close().unwrap();
    // The attributes of the container, as this backend reports them.
    let a = dfs.attributes().unwrap();
    assert_eq!(a.consistency, daos::Consistency::Relaxed);
    assert_eq!(a.chunk_size, 1 << 20);
    assert_eq!(a.hints, "");
    assert!(m.calls("dfs_obj_get_info") >= 10);
}

#[test]
fn write_with_applies_layout_at_creation_only() {
    use daos::{CreateLayout, ObjectClass};
    let (m, dfs) = mount();
    let mut first = CreateLayout::default();
    first.object_class = Some(ObjectClass::RP_2G1);
    first.chunk_size = Some(16384);
    first.mode = Some(0o600);
    // Missing parents are created; the file gets what was asked for.
    dfs.write_with("/new/dirs/f", b"first content", &first)
        .unwrap();
    assert_eq!(dfs.read("/new/dirs/f").unwrap(), b"first content");
    let made = dfs.layout("/new/dirs/f").unwrap();
    assert_eq!(made.object_class, ObjectClass::RP_2G1);
    assert_eq!(made.chunk_size, 16384);
    assert_eq!(dfs.metadata("/new/dirs/f").unwrap().mode() & 0o7777, 0o600);
    assert!(dfs.metadata("/new/dirs").unwrap().is_dir());
    // An overwrite with other valid values replaces the bytes only.
    let mut second = CreateLayout::default();
    second.object_class = Some(ObjectClass::RP_3G1);
    second.chunk_size = Some(4096);
    second.mode = Some(0o644);
    dfs.write_with("/new/dirs/f", b"second", &second).unwrap();
    assert_eq!(dfs.read("/new/dirs/f").unwrap(), b"second");
    assert_eq!(dfs.layout("/new/dirs/f").unwrap(), made);
    assert_eq!(dfs.metadata("/new/dirs/f").unwrap().mode() & 0o7777, 0o600);
    // Empty data truncates.
    dfs.write_with("/new/dirs/f", b"", &second).unwrap();
    assert_eq!(dfs.metadata("/new/dirs/f").unwrap().len(), 0);
    assert_eq!(dfs.layout("/new/dirs/f").unwrap(), made);
    // Nothing set: the defaults, as `write` gives them.
    dfs.write_with("/new/plain", b"p", &CreateLayout::default())
        .unwrap();
    dfs.write("/new/written", b"w").unwrap();
    let (plain, written) = (
        dfs.layout("/new/plain").unwrap(),
        dfs.layout("/new/written").unwrap(),
    );
    assert_eq!(
        (plain.object_class, plain.chunk_size),
        (written.object_class, written.chunk_size)
    );
    assert_eq!(dfs.metadata("/new/plain").unwrap().mode() & 0o7777, 0o644);
    // One field alone.
    let mut chunk_only = CreateLayout::default();
    chunk_only.chunk_size = Some(1 << 16);
    dfs.write_with("/new/chunk", b"c", &chunk_only).unwrap();
    let chunk = dfs.layout("/new/chunk").unwrap();
    assert_eq!(chunk.chunk_size, 1 << 16);
    assert_eq!(chunk.object_class, written.object_class);
    // Path rules are those of `write`.
    assert!(matches!(
        dfs.write_with("/new/dir/", b"x", &first),
        Err(Error::InvalidPath { .. })
    ));
    assert_eq!(
        errno(&dfs.write_with("/new", b"x", &first).unwrap_err()),
        Some(libc::EINVAL),
        "a directory under that name"
    );
    assert!(m.calls("dfs_open") >= 7);
}

#[test]
fn write_with_unusable_class_fails_only_for_a_new_file() {
    use daos::{CreateLayout, ObjectClass};
    let (m, dfs) = mount();
    dfs.write("/old", b"before").unwrap();
    let before = dfs.layout("/old").unwrap();
    // More shards per group than the pool of this backend has targets
    // (8), more groups than its targets hold (two replicas in 8 groups),
    // and an id that is no class.
    let rp_2g8 = ObjectClass::from_id(ObjectClass::RP_2G1.id() - 1 + 8);
    for class in [
        ObjectClass::EC_16P2G1,
        rp_2g8,
        ObjectClass::from_id(0x3100_0001),
    ] {
        let mut bad = CreateLayout::default();
        bad.object_class = Some(class);
        let writes = m.calls("dfs_write");
        let e = dfs.write_with("/fresh", b"x", &bad).unwrap_err();
        assert!(
            matches!(
                e,
                Error::Dfs {
                    op: "dfs_open",
                    errno: libc::EINVAL,
                    ..
                }
            ),
            "{class:?}: {e}"
        );
        assert_eq!(m.calls("dfs_write"), writes);
        assert!(!dfs.exists("/fresh").unwrap());
        // An existing file keeps its object and gets the new content.
        dfs.write_with("/old", b"after", &bad).unwrap();
        assert_eq!(dfs.read("/old").unwrap(), b"after");
        assert_eq!(dfs.layout("/old").unwrap(), before);
    }
    // The same through the open options.
    let mut options = OpenOptions::new();
    options
        .write(true)
        .create(true)
        .truncate(true)
        .object_class(ObjectClass::EC_16P2G1.id());
    let e = dfs.open_with("/fresh", &options).unwrap_err();
    assert_eq!(errno(&e), Some(libc::EINVAL));
    dfs.open_with("/old", &options).unwrap();
    assert_eq!(dfs.metadata("/old").unwrap().len(), 0);
    // What fits: 8 single shards, 4 groups of two replicas, and "all
    // groups", which is sized to the pool.
    for (name, class, groups) in [
        ("s8", ObjectClass::from_id(ObjectClass::S1.id() - 1 + 8), 8),
        (
            "rp4",
            ObjectClass::from_id(ObjectClass::RP_2G1.id() - 1 + 4),
            4,
        ),
        ("rpx", ObjectClass::RP_2GX, 4),
        ("ecx", ObjectClass::EC_4P2GX, 1),
    ] {
        let mut ok = CreateLayout::default();
        ok.object_class = Some(class);
        let path = format!("/fits-{name}");
        dfs.write_with(&path, b"x", &ok).unwrap();
        assert_eq!(
            dfs.layout(&path).unwrap().object_id.groups(),
            groups,
            "{name}"
        );
    }
    // Without create the class is not looked at.
    let f = dfs
        .open_with(
            "/old",
            OpenOptions::new()
                .read(true)
                .object_class(ObjectClass::EC_16P2G1.id()),
        )
        .unwrap();
    assert_eq!(f.size().unwrap(), 0);
}

/// `Container::generate_oid` tells beforehand whether a class with a fixed
/// number of groups can be used, and creating a directory refuses the same
/// classes, but not for a name that exists.
#[test]
fn an_unusable_class_is_found_by_an_object_id() {
    use daos::obj::ClassHints;
    use daos::{ObjectClass, ObjectType};
    let (_m, dfs) = mount();
    let cont = dfs.container_handle().unwrap();
    let id = |class| cont.generate_oid(1, 0, ObjectType::ArrayByte, class, ClassHints::default());
    // More groups than the 8 targets hold, more shards per group, no class.
    let rp_2g8 = ObjectClass::from_id(ObjectClass::RP_2G1.id() - 1 + 8);
    for class in [
        rp_2g8,
        ObjectClass::EC_16P2G1,
        ObjectClass::from_id(0x3100_0001),
    ] {
        let e = id(class).unwrap_err();
        assert!(
            matches!(&e, Error::Daos { code, .. } if code.name() == "DER_INVAL"),
            "{class:?}: {e}"
        );
    }
    for class in [ObjectClass::RP_2G1, ObjectClass::SX, ObjectClass::EC_4P2GX] {
        id(class).unwrap();
    }
    dfs.create_dir("/old").unwrap();
    let e = dfs.create_dir_with("/new", rp_2g8).unwrap_err();
    assert_eq!(errno(&e), Some(libc::EINVAL), "{e}");
    assert!(!dfs.exists("/new").unwrap());
    let e = dfs.create_dir_with("/old", rp_2g8).unwrap_err();
    assert_eq!(errno(&e), Some(libc::EEXIST), "{e}");
    dfs.create_dir_with("/new", ObjectClass::RP_2G1).unwrap();
}

/// The class a new file would inherit from its directory is treated like
/// one named in the call.
#[test]
fn inherited_unusable_class_fails_only_for_a_new_file() {
    use daos::{CreateLayout, DirDefaults, ObjectClass};
    let (m, dfs) = mount();
    dfs.create_dir("/d").unwrap();
    dfs.write("/d/old", b"before").unwrap();
    let before = dfs.layout("/d/old").unwrap();
    // Two replicas in 8 groups on the 8 targets of this backend.
    let mut defaults = DirDefaults::default();
    defaults.object_class = Some(ObjectClass::from_id(ObjectClass::RP_2G1.id() - 1 + 8));
    dfs.set_dir_defaults("/d", &defaults).unwrap();
    let writes = m.calls("dfs_write");
    for e in [
        dfs.write_with("/d/fresh", b"x", &CreateLayout::default())
            .unwrap_err(),
        dfs.write("/d/fresh", b"x").unwrap_err(),
    ] {
        assert!(
            matches!(
                e,
                Error::Dfs {
                    op: "dfs_open",
                    errno: libc::EINVAL,
                    ..
                }
            ),
            "{e}"
        );
    }
    assert_eq!(m.calls("dfs_write"), writes);
    assert!(!dfs.exists("/d/fresh").unwrap());
    dfs.write("/d/old", b"after").unwrap();
    assert_eq!(dfs.read("/d/old").unwrap(), b"after");
    assert_eq!(dfs.layout("/d/old").unwrap(), before);
    // A class in the call comes first, and an open without create does not
    // look at any.
    let mut fits = CreateLayout::default();
    fits.object_class = Some(ObjectClass::RP_2G1);
    dfs.write_with("/d/fits", b"new", &fits).unwrap();
    assert_eq!(dfs.read("/d/fits").unwrap(), b"new");
    assert_eq!(
        dfs.layout("/d/fits").unwrap().object_class,
        ObjectClass::RP_2G1
    );
}

/// A file with chunk size `chunk` and content `data`, open read-write.
fn chunked_file(dfs: &Dfs, path: &str, chunk: u64, data: &[u8]) -> daos::File {
    let f = dfs
        .open_with(
            path,
            OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .chunk_size(chunk),
        )
        .unwrap();
    f.write_all_at(data, 0).unwrap();
    f
}

/// Size and content through the open handle and through a new open.
fn content(dfs: &Dfs, f: &daos::File) -> Vec<u8> {
    let size = f.size().unwrap() as usize;
    let mut through_handle = vec![0u8; size];
    f.read_exact_at(&mut through_handle, 0).unwrap();
    let reopened = dfs.read(f.path()).unwrap();
    assert_eq!(through_handle, reopened);
    assert_eq!(dfs.metadata(f.path()).unwrap().len(), size as u64);
    reopened
}

#[test]
fn set_len_and_punch_results() {
    let (m, dfs) = mount();
    let f = chunked_file(&dfs, "/f", 4, b"ABCDEFGH");
    assert_eq!(f.layout().unwrap().chunk_size, 4);
    // Shrink, then extend: the new part reads as zeros.
    f.set_len(2).unwrap();
    assert_eq!(content(&dfs, &f), b"AB");
    f.set_len(6).unwrap();
    assert_eq!(content(&dfs, &f), b"AB\0\0\0\0");
    // Written again, so that the two punches below have data to remove.
    f.write_all_at(b"ABCDEFGH", 0).unwrap();
    assert_eq!(content(&dfs, &f), b"ABCDEFGH");
    // A hole inside the file keeps the size.
    f.punch(2, 2).unwrap();
    assert_eq!(content(&dfs, &f), b"AB\0\0EFGH");
    // A range that passes the end truncates to its offset.
    f.punch(6, 10).unwrap();
    assert_eq!(content(&dfs, &f), b"AB\0\0EF");
    // At the end and behind it: nothing changes.
    let calls = m.calls("dfs_punch");
    f.punch(6, 1).unwrap();
    f.punch(7, 100).unwrap();
    assert_eq!(m.calls("dfs_punch"), calls + 2);
    // Empty ranges (also at an offset the size rule would refuse for a
    // range with bytes in it) change nothing and are not sent to DFS.
    f.punch(3, 0).unwrap();
    f.punch(5, 0).unwrap();
    f.punch(6, 0).unwrap();
    assert_eq!(m.calls("dfs_punch"), calls + 2);
    assert_eq!(content(&dfs, &f), b"AB\0\0EF");
    // The largest length that is not the reserved one.
    f.punch(2, u64::MAX - 1).unwrap();
    assert_eq!(content(&dfs, &f), b"AB");
    f.set_len(0).unwrap();
    assert_eq!(content(&dfs, &f), b"");
    f.set_len(4).unwrap();
    assert_eq!(content(&dfs, &f), b"\0\0\0\0");
    // A range that ends exactly at the end truncates as well.
    f.write_all_at(b"ABCDEFGH", 0).unwrap();
    f.punch(4, 4).unwrap();
    assert_eq!(content(&dfs, &f), b"ABCD");
    f.close().unwrap();
}

#[test]
fn sizes_one_past_a_chunk_start_are_refused() {
    let (m, dfs) = mount();
    let unsupported = |r: Result<(), Error>| {
        assert!(matches!(r, Err(Error::Unsupported { .. })), "{r:?}");
    };
    // The default chunk size: only size 1 is one past a chunk start here.
    let abc = chunked_file(&dfs, "/abc", 0, b"ABC");
    unsupported(abc.set_len(1));
    unsupported(abc.punch(1, 2));
    unsupported(abc.punch(1, 1));
    unsupported(abc.set_len((1 << 20) + 1));
    // Chunk size 4: 1, 5, 9, ...
    let four = chunked_file(&dfs, "/four", 4, b"ABC");
    unsupported(four.set_len(1));
    unsupported(four.set_len(5));
    unsupported(four.punch(5, 1));
    unsupported(four.punch(9, 100));
    // Chunk size 1: every byte starts a chunk, so every size but 0 is one
    // past a chunk start.
    let one = chunked_file(&dfs, "/one", 1, b"ABC");
    unsupported(one.set_len(3));
    unsupported(one.set_len(2));
    unsupported(one.punch(2, 1));
    assert_eq!(m.calls("dfs_punch"), 0);
    for f in [&abc, &four, &one] {
        assert_eq!(content(&dfs, f), b"ABC");
    }
    // What is not in that class goes through.
    four.set_len(4).unwrap();
    four.set_len(6).unwrap();
    four.set_len(3).unwrap();
    one.set_len(0).unwrap();
    one.punch(1, 0).unwrap();
    abc.set_len(2).unwrap();
    assert_eq!(m.calls("dfs_punch"), 5);
    assert_eq!(content(&dfs, &four), b"ABC");
    assert_eq!(content(&dfs, &one), b"");
    assert_eq!(content(&dfs, &abc), b"AB");
}

/// `DFS_USE_DTX` of the process decides how the backend moves an entry, as the mount says.
#[test]
fn dtx_variable_of_the_process() {
    use daos::{DirDefaults, EffectiveConsistency};
    // Other tests mount at the same time, so the variable is set for another process.
    const CHILD: &str = "RUST_DAOS_TEST_DTX_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "dtx_variable_of_the_process"])
            .envs([(CHILD, "1"), ("DFS_USE_DTX", "1")])
            .output()
            .unwrap();
        assert!(out.status.success(), "{out:?}");
        return;
    }
    let (_m, dfs) = mount();
    assert_eq!(dfs.effective_consistency(), EffectiveConsistency::Dtx);
    dfs.create_dir("/a").unwrap();
    dfs.create_dir("/b").unwrap();
    dfs.rename_dir("/a", "/b").unwrap();
    assert!(dfs.metadata("/b").unwrap().is_dir());
    // With DTX a change on the condition that the name is there fails for some time.
    let mut defaults = DirDefaults::default();
    defaults.chunk_size = Some(1 << 16);
    match dfs.set_dir_defaults("/b", &defaults) {
        Err(Error::Dfs { op, errno, .. }) => {
            assert_eq!((op, errno), ("dfs_obj_set_chunk_size", libc::ENOENT))
        }
        other => panic!("{other:?}"),
    }
}
