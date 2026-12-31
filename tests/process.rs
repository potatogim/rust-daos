// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Fork and process-global cases over the in-memory backend (feature
//! `mock`). Each case runs in its own subprocess.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::*;
use daos::mock::MemDfs;
use daos::{Dfs, Error};

#[global_allocator]
static ALLOCATOR: CountingAlloc = CountingAlloc;

fn is_forked<T>(r: Result<T, Error>) -> bool {
    matches!(r, Err(Error::Forked { .. }))
}

/// A process that used only the in-memory backend never initialised DAOS,
/// and neither has its child.
fn not_initialized() -> bool {
    matches!(daos::init_state(), daos::InitState::NotInitialized)
}

fn fork_refuses_inherited_handles() {
    let mem = Arc::new(MemDfs::new());
    let dfs = Dfs::connect_mock(mem.clone()).unwrap();
    dfs.write("/f", b"abc").unwrap();
    let file = dfs.open("/f").unwrap();
    let rd = dfs.read_dir("/").unwrap();
    let w = dfs.writer("/w").unwrap();
    let m = mem.clone();
    let code = fork_and_wait(move || {
        let ops = [
            "dfs_release",
            "dfs_umount",
            "daos_cont_close",
            "daos_pool_disconnect",
            "dfs_lookup",
            "dfs_lookup_rel",
            "dfs_stat",
            "dfs_read",
        ];
        let before: Vec<u64> = ops.iter().map(|o| m.calls(o)).collect();
        let mut ok = not_initialized();
        ok &= is_forked(Dfs::connect_mock(m.clone()));
        ok &= is_forked(dfs.metadata("/f"));
        ok &= is_forked(dfs.create_dir("/d"));
        ok &= is_forked(file.read_at(&mut [0u8; 3], 0));
        ok &= is_forked(file.size());
        ok &= is_forked(dfs.close(Duration::from_secs(1)));
        let mut rd = rd;
        ok &= is_forked(rd.next().unwrap());
        let mut w = w;
        ok &= is_forked(w.write_all(b"x"));
        ok &= is_forked(file.close());
        ok &= dfs.is_closed();
        drop((rd, w, dfs));
        let after: Vec<u64> = ops.iter().map(|o| m.calls(o)).collect();
        ok &= before == after;
        ok &= m.open_mounts() == 1;
        i32::from(!ok)
    });
    assert_eq!(code, 0);
    // The parent is unaffected.
    assert_eq!(
        Dfs::connect_mock(mem.clone()).unwrap().read("/f").unwrap(),
        b"abc"
    );
}

fn fork_child_with_parent_thread_inside_a_call() {
    let mem = Arc::new(MemDfs::new());
    let dfs = Dfs::connect_mock(mem.clone()).unwrap();
    dfs.write("/f", b"abc").unwrap();
    // A parent thread blocks inside dfs_get_size, holding the mount gate
    // shared; MemDfs's own mutexes are free.
    let pause = mem.pause_next("dfs_get_size");
    let f = dfs.open("/f").unwrap();
    let t = std::thread::spawn(move || f.size());
    assert!(pause.wait_entered(Duration::from_secs(5)));
    let d = dfs.clone();
    let code = fork_and_wait(move || {
        let start = std::time::Instant::now();
        let ok = not_initialized()
            && is_forked(d.metadata("/f"))
            && is_forked(d.close(Duration::from_secs(5)));
        drop(d);
        i32::from(!(ok && start.elapsed() < Duration::from_millis(500)))
    });
    pause.release();
    assert_eq!(t.join().unwrap().unwrap(), 3);
    assert_eq!(code, 0);
}

fn fork_before_connect_is_fine() {
    let code = fork_and_wait(|| {
        let mem = Arc::new(MemDfs::new());
        let dfs = Dfs::connect_mock(mem).unwrap();
        dfs.write("/x", b"1").unwrap();
        let ok = dfs.read("/x").unwrap() == b"1" && not_initialized();
        i32::from(!ok)
    });
    assert_eq!(code, 0);
}

/// Every new type refuses use in a fork child, and drops there make no
/// backend call.
fn fork_refuses_libdaos_handles() {
    use daos::cont::ContainerOptions;
    use daos::obj::{ClassHints, ObjectClass, ObjectType, OpenMode};
    use daos::pool::PoolOptions;
    let mem = Arc::new(MemDfs::new());
    let pool = daos::Pool::connect_mock(mem.clone(), &PoolOptions::new("p")).unwrap();
    let c = daos::Container::open_mock(mem.clone(), &ContainerOptions::new("p", "c")).unwrap();
    let ids = c.oid_allocator();
    let new = |t| ids.next(t, ObjectClass::S1, ClassHints::default()).unwrap();
    let o = c
        .object(new(ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    o.put_single(None, b"d", b"a", b"v").unwrap();
    let kv = c
        .kv(new(ObjectType::KvHashed), OpenMode::ReadWrite)
        .unwrap();
    let a = c.array_create(new(ObjectType::Array), 1, 64).unwrap();
    let it = o.dkeys().unwrap();
    let m = mem.clone();
    let code = fork_and_wait(move || {
        let ops = [
            "daos_obj_close",
            "daos_kv_close",
            "daos_array_close",
            "daos_cont_close",
            "daos_pool_disconnect",
            "daos_obj_fetch",
            "daos_tx_open",
            "daos_obj_punch_dkeys",
            "daos_obj_punch_akeys",
            "daos_obj_query_key",
        ];
        let before: Vec<u64> = ops.iter().map(|o| m.calls(o)).collect();
        let mut ok = not_initialized();
        ok &= is_forked(pool.query());
        ok &= is_forked(c.query());
        ok &= is_forked(c.tx(daos::tx::TxMode::ReadWrite));
        ok &= is_forked(o.get_single_vec(None, b"d", b"a"));
        ok &= is_forked(kv.get(None, "k"));
        ok &= is_forked(a.size(None));
        // Empty requests are checked before the no-op.
        ok &= is_forked(a.read_at(None, 0, &mut []));
        ok &= is_forked(a.write_at(None, 0, &[]));
        ok &= is_forked(a.punch(None, &[]));
        ok &= is_forked(o.punch_dkeys(None, &[]));
        ok &= is_forked(o.punch_akeys(None, b"d", &[]));
        ok &= is_forked(o.punch_dkey_with(None, daos::obj::Cond::PUNCH, b"d"));
        ok &= is_forked(o.punch_akeys_with(None, daos::obj::Cond::PUNCH, b"d", &[b"a"]));
        ok &= is_forked(o.query_recx(
            None,
            daos::obj::Extreme::Max,
            daos::obj::KeyLevel::Given(1),
            b"a",
        ));
        ok &= is_forked(c.close(Duration::from_secs(1)));
        ok &= is_forked(pool.close(Duration::from_secs(1)));
        ok &= is_forked(daos::Pool::connect_mock(m.clone(), &PoolOptions::new("p")));
        let mut it = it;
        ok &= is_forked(it.next().unwrap());
        drop((it, a, kv, o, c, pool));
        let after: Vec<u64> = ops.iter().map(|o| m.calls(o)).collect();
        ok &= before == after;
        i32::from(!ok)
    });
    assert_eq!(code, 0);
}

/// A listing of an erasure-code object for which the library keeps memory: a
/// child that drops it, or calls `finish`, makes no list call and counts
/// nothing, and the parent runs its own out.
fn fork_child_drops_an_attached_listing_without_a_call() {
    use daos::cont::ContainerOptions;
    use daos::obj::{ClassHints, ObjectClass, ObjectType, OpenMode};
    let mem = Arc::new(MemDfs::new());
    let c = daos::Container::open_mock(mem.clone(), &ContainerOptions::new("p", "c")).unwrap();
    let oid = c
        .oid_allocator()
        .next(
            ObjectType::MultiHashed,
            ObjectClass::EC_2P1G1,
            ClassHints::default(),
        )
        .unwrap();
    let o = c.object(oid, OpenMode::ReadWrite).unwrap();
    for i in 0..1000 {
        o.put_single(None, format!("k{i:04}").as_bytes(), b"a", b"v")
            .unwrap();
    }
    let calls = || mem.calls("daos_obj_list_dkey");
    let leaked = || mem.stats().enumerations_leaked;
    let mut it = Some(o.dkeys().unwrap());
    let first = it.as_mut().unwrap().next_batch().unwrap().unwrap().count();
    assert_eq!((first, calls(), leaked()), (128, 1, 0));
    let code = fork_and_wait(|| {
        drop(it.take());
        i32::from((calls(), leaked()) != (1, 0))
    });
    assert_eq!(code, 0);
    let code = fork_and_wait(|| {
        let ok = is_forked(it.take().unwrap().finish());
        i32::from(!ok || (calls(), leaked()) != (1, 0))
    });
    assert_eq!(code, 0);
    drop(it);
    assert_eq!((calls(), leaked()), (8, 0));
}

/// A child forked while parent threads hold the registry lock (a connect in
/// progress) and the allocator's range lock (inside `daos_cont_alloc_oids`)
/// gets `Forked` from `destroy_container` and `OidAllocator::next` at once.
fn fork_child_does_not_hang_on_registry_or_allocator_locks() {
    use daos::cont::ContainerOptions;
    use daos::obj::{ClassHints, ObjectClass, ObjectType};
    use daos::pool::PoolOptions;
    let mem = Arc::new(MemDfs::new());
    let pool = daos::Pool::connect_mock(mem.clone(), &PoolOptions::new("p")).unwrap();
    let c = daos::Container::open_mock(mem.clone(), &ContainerOptions::new("p", "c")).unwrap();
    let ids = Arc::new(c.oid_allocator());
    let next = |ids: &daos::obj::OidAllocator| {
        ids.next(
            ObjectType::MultiHashed,
            ObjectClass::S1,
            ClassHints::default(),
        )
    };
    let pause = mem.pause_next("daos_cont_alloc_oids");
    let ids2 = ids.clone();
    let t = std::thread::spawn(move || next(&ids2).map(|_| ()));
    assert!(pause.wait_entered(Duration::from_secs(5)));
    // This thread holds the registry lock across the fork.
    let hold = mem.hold_registry_lock();
    let code = fork_and_wait(|| {
        let start = std::time::Instant::now();
        let ok = not_initialized()
            && is_forked(next(&ids))
            && is_forked(pool.destroy_container("other", false));
        i32::from(!(ok && start.elapsed() < Duration::from_millis(500)))
    });
    drop(hold);
    pause.release();
    t.join().unwrap().unwrap();
    assert_eq!(code, 0);
    next(&ids).unwrap();
}

/// A child of a process that used only the in-memory backend owns the
/// process state: `library_info` reaches the loader (here an absent library)
/// instead of returning `Forked`.
fn fork_after_mock_use_reaches_the_loader() {
    let mem = Arc::new(MemDfs::new());
    let dfs = Dfs::connect_mock(mem).unwrap();
    dfs.write("/x", b"1").unwrap();
    std::env::set_var(daos::LIBDFS_ENV, "/nonexistent/dir/libdfs.so");
    let code = fork_and_wait(|| {
        if !not_initialized() {
            return 2;
        }
        i32::from(!matches!(
            daos::library_info(),
            Err(Error::LibraryNotFound { .. })
        ))
    });
    assert_eq!(code, 0);
    assert!(matches!(
        daos::library_info(),
        Err(Error::LibraryNotFound { .. })
    ));
}

/// A directory `dir` with `n` files.
fn dir_with(dfs: &Dfs, dir: &str, n: usize) {
    dfs.create_dir(dir).unwrap();
    for i in 0..n {
        dfs.write(&format!("{dir}/f{i}"), b"").unwrap();
    }
}

/// The child part of the iterator cases: `Forked` once, then `None`.
fn refused_once_then_none(iter: &mut daos::ReadDir) -> i32 {
    if !not_initialized() {
        return 3;
    }
    if !matches!(iter.next(), Some(Err(Error::Forked { .. }))) {
        return 1;
    }
    if iter.next().is_some() {
        return 2;
    }
    0
}

/// A raw clone child (no atfork handler runs, its own pid) is refused on
/// every call of inherited handles.
#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
fn raw_clone_child_is_refused_on_every_call() {
    use daos::cont::ContainerOptions;
    use daos::obj::{ClassHints, ObjectClass, ObjectType};
    let mem = Arc::new(MemDfs::new());
    let dfs = Dfs::connect_mock(mem.clone()).unwrap();
    dfs.write("/f", b"abc").unwrap();
    dir_with(&dfs, "/d", 2);
    let file = dfs.open("/f").unwrap();
    let c = daos::Container::open_mock(mem.clone(), &ContainerOptions::new("p", "c")).unwrap();
    let ids = c.oid_allocator();
    let next = || {
        ids.next(
            ObjectType::MultiHashed,
            ObjectClass::S1,
            ClassHints::default(),
        )
    };
    next().unwrap();
    let mut iter = dfs.read_dir("/d").unwrap();
    assert!(matches!(iter.next(), Some(Ok(_))));
    let only_ref = Arc::new(MemDfs::new());
    let code = raw_clone_and_wait(|| {
        let mut ok = not_initialized();
        ok &= is_forked(file.size());
        ok &= is_forked(file.read_at(&mut [0u8; 3], 0));
        ok &= is_forked(dfs.metadata("/f"));
        ok &= is_forked(next());
        // A lock of the allocator may be held for ever here: a refusal must
        // neither allocate nor free.
        let before = CountingAlloc::calls();
        ok &= is_forked(Dfs::connect_mock(mem.clone()));
        ok &= is_forked(Dfs::connect_mock(only_ref));
        ok &= CountingAlloc::calls() == before;
        ok &= is_forked(iter.next().unwrap());
        i32::from(!ok)
    });
    assert_eq!(code, 0);
    assert_eq!(file.size().unwrap(), 3);
    next().unwrap();
    assert!(matches!(iter.next(), Some(Ok(_))));
}

/// More names than one batch of 1,024: names were buffered at the fork.
fn fork_child_iterator_refuses_buffered_names() {
    let dfs = Dfs::connect_mock(Arc::new(MemDfs::new())).unwrap();
    dir_with(&dfs, "/d", 1_100);
    let mut iter = dfs.read_dir("/d").unwrap();
    assert!(matches!(iter.next(), Some(Ok(_))));
    assert_eq!(fork_and_wait(|| refused_once_then_none(&mut iter)), 0);
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    assert_eq!(raw_clone_and_wait(|| refused_once_then_none(&mut iter)), 0);
    let mut seen = 1;
    for e in iter {
        e.unwrap();
        seen += 1;
    }
    assert_eq!(seen, 1_100);
}

/// The listing with metadata, with more entries than one batch of 128.
fn fork_child_plus_iterator_refuses_buffered_entries() {
    let dfs = Dfs::connect_mock(Arc::new(MemDfs::new())).unwrap();
    dir_with(&dfs, "/d", 300);
    let mut iter = dfs.read_dir_plus("/d").unwrap();
    assert!(matches!(iter.next(), Some(Ok(_))));
    let child = |iter: &mut daos::ReadDirPlus| {
        if !not_initialized() {
            return 3;
        }
        if !matches!(iter.next(), Some(Err(Error::Forked { .. }))) {
            return 1;
        }
        if iter.next().is_some() {
            return 2;
        }
        0
    };
    assert_eq!(fork_and_wait(|| child(&mut iter)), 0);
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    assert_eq!(raw_clone_and_wait(|| child(&mut iter)), 0);
    let mut seen = 1;
    for e in iter {
        e.unwrap();
        seen += 1;
    }
    assert_eq!(seen, 300);
}

/// The listing reached its end: the last names are buffered at the fork.
fn fork_child_iterator_refuses_the_final_batch() {
    let dfs = Dfs::connect_mock(Arc::new(MemDfs::new())).unwrap();
    dir_with(&dfs, "/d", 3);
    let mut iter = dfs.read_dir("/d").unwrap();
    assert!(matches!(iter.next(), Some(Ok(_))));
    assert_eq!(fork_and_wait(|| refused_once_then_none(&mut iter)), 0);
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    assert_eq!(raw_clone_and_wait(|| refused_once_then_none(&mut iter)), 0);
    assert!(matches!(iter.next(), Some(Ok(_))));
    assert!(matches!(iter.next(), Some(Ok(_))));
    assert!(iter.next().is_none());
}

/// An iterator that ended with an error before the fork stays ended.
fn fork_child_of_a_failed_iterator_gets_none() {
    let mem = Arc::new(MemDfs::new());
    let dfs = Dfs::connect_mock(mem.clone()).unwrap();
    dfs.create_dir("/e").unwrap();
    mem.fail_next("dfs_iterate", libc::EIO);
    let mut iter = dfs.read_dir("/e").unwrap();
    assert!(iter.next().unwrap().is_err());
    assert_eq!(
        fork_and_wait(|| i32::from(!not_initialized() || iter.next().is_some())),
        0
    );
    assert!(iter.next().is_none());
}

/// A process that only used the in-memory backend never initialised; neither
/// has a fork child of it, and asking does not wait.
fn init_state_without_init_and_in_a_fork_child() {
    let mem = Arc::new(MemDfs::new());
    let dfs = Dfs::connect_mock(mem).unwrap();
    dfs.write("/f", b"x").unwrap();
    assert!(matches!(
        daos::init_state(),
        daos::InitState::NotInitialized
    ));
    let code = fork_and_wait(|| {
        let start = std::time::Instant::now();
        let ok = matches!(daos::init_state(), daos::InitState::NotInitialized);
        let quick = start.elapsed() < Duration::from_secs(2);
        i32::from(!(ok && quick))
    });
    assert_eq!(code, 0);
}

/// A parent with a thread-mode queue, one held operation and its reaper
/// stopped inside the poll; the child is refused everything.
#[cfg(feature = "eq")]
fn fork_child_refuses_queue_and_operations() {
    use daos::eq::{Eq, EqOptions, Waited};
    let mem = Arc::new(MemDfs::new());
    let dfs = Dfs::connect_mock(mem.clone()).unwrap();
    let f = dfs.create("/f").unwrap();
    let eq = Eq::new_mock(mem.clone(), &EqOptions::new()).unwrap();
    let hold = mem.hold_completions();
    let op = eq.write_at(&f, vec![1u8; 8], 0).unwrap();
    assert!(hold.wait_held(1, Duration::from_secs(5)));
    let pause = mem.pause_next("daos_eq_poll");
    assert!(pause.wait_entered(Duration::from_secs(5)));
    let code = fork_and_wait(|| {
        let forked = |e: &Error| matches!(e, Error::Forked { .. });
        let buf = vec![2u8; 8];
        let p = buf.as_ptr();
        let ok = match eq.write_at(&f, buf, 0) {
            Err(r) => {
                forked(&r.error) && r.buf.as_ptr() == p && {
                    std::mem::forget(r.buf);
                    true
                }
            }
            Ok(_) => false,
        } && match eq.read_at(&f, vec![0u8; 8], 0) {
            Err(r) => {
                forked(&r.error) && {
                    std::mem::forget(r.buf);
                    true
                }
            }
            Ok(_) => false,
        } && match eq.read_at(&f, Vec::new(), 0) {
            Err(r) => {
                forked(&r.error) && {
                    std::mem::forget(r.buf);
                    true
                }
            }
            Ok(_) => false,
        } && is_forked(eq.poll(Duration::ZERO))
            && is_forked(eq.close(Duration::from_secs(1)));
        i32::from(!ok)
    });
    pause.release();
    drop(hold);
    assert!(matches!(op.wait(Duration::from_secs(5)), Waited::Done(_)));
    eq.close(Duration::from_secs(5)).unwrap();
    assert_eq!(code, 0);
}

fn main() {
    let mut cases = vec![
        case(
            "fork_child_does_not_hang_on_registry_or_allocator_locks",
            fork_child_does_not_hang_on_registry_or_allocator_locks,
        ),
        case("fork_refuses_libdaos_handles", fork_refuses_libdaos_handles),
        case(
            "fork_refuses_inherited_handles",
            fork_refuses_inherited_handles,
        ),
        case(
            "fork_child_with_parent_thread_inside_a_call",
            fork_child_with_parent_thread_inside_a_call,
        ),
        case("fork_before_connect_is_fine", fork_before_connect_is_fine),
        case(
            "fork_child_drops_an_attached_listing_without_a_call",
            fork_child_drops_an_attached_listing_without_a_call,
        ),
        case(
            "fork_after_mock_use_reaches_the_loader",
            fork_after_mock_use_reaches_the_loader,
        ),
        case(
            "fork_child_iterator_refuses_buffered_names",
            fork_child_iterator_refuses_buffered_names,
        ),
        case(
            "fork_child_plus_iterator_refuses_buffered_entries",
            fork_child_plus_iterator_refuses_buffered_entries,
        ),
        case(
            "fork_child_iterator_refuses_the_final_batch",
            fork_child_iterator_refuses_the_final_batch,
        ),
        case(
            "fork_child_of_a_failed_iterator_gets_none",
            fork_child_of_a_failed_iterator_gets_none,
        ),
        case(
            "init_state_without_init_and_in_a_fork_child",
            init_state_without_init_and_in_a_fork_child,
        ),
    ];
    #[cfg(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    cases.push(case(
        "raw_clone_child_is_refused_on_every_call",
        raw_clone_child_is_refused_on_every_call,
    ));
    #[cfg(feature = "eq")]
    cases.push(case(
        "fork_child_refuses_queue_and_operations",
        fork_child_refuses_queue_and_operations,
    ));
    run_main(&cases, Vec::new);
}
