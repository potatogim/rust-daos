// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Pools, containers, objects, key-value objects, arrays and transactions
//! over the in-memory backend (feature `mock`). No DAOS needed.

mod common;

use std::sync::{mpsc, Arc};
use std::thread;
use std::time::{Duration, Instant};

use common::{
    check_a_punch_of_cells, check_after_a_forced_destroy, check_akey_listing_in_a_transaction,
    check_an_evicted_handle, check_conditional_punches, check_conditions, check_one_value,
    check_other_kind, check_reads_of_the_other_kind, check_refused_updates, check_the_last_cells,
};
use daos::array::ArrayRange;
use daos::cont::{ContainerCreate, ContainerOptions, Layout, RedundancyLevel};
use daos::kv::KV_AKEY;
use daos::mock::MemDaos;
use daos::obj::{
    key_u64, u64_key, ClassHints, Cond, Extreme, KeyLevel, KeyQuery, ObjectClass, ObjectId,
    ObjectType, OpenMode, Recx,
};
use daos::pool::{Access, PoolOptions};
use daos::tx::{TxMode, TxOptions};
use daos::{ConnectOptions, Container, Dfs, Error, Health, Pool};

const T: Duration = Duration::from_secs(5);

fn backend() -> Arc<MemDaos> {
    Arc::new(MemDaos::new())
}

fn cont(mem: &Arc<MemDaos>, name: &str) -> Container {
    Container::open_mock(mem.clone(), &ContainerOptions::new("pool", name)).unwrap()
}

fn oid(c: &Container, ty: ObjectType) -> ObjectId {
    c.oid_allocator()
        .next(ty, ObjectClass::UNKNOWN, ClassHints::default())
        .unwrap()
}

// -- pools and containers -------------------------------------------------------

#[test]
fn handles_after_a_forced_destroy() {
    let mem = backend();
    let pool = Pool::connect_mock(mem.clone(), &PoolOptions::new("pool")).unwrap();
    let posix = ContainerCreate::new().layout(Layout::Posix);
    pool.create_container(&posix.chunk_size(4 << 20).label("forced"))
        .unwrap();
    let c = cont(&mem, "forced");
    let id = oid(&c, ObjectType::MultiHashed);
    let uuid = c.uuid().to_string();
    check_after_a_forced_destroy(c, id, || pool.destroy_container(&uuid, true).unwrap());
    assert_eq!(pool.list_containers().unwrap().len(), 0);
}

/// A handle that the servers forgot is not in their count, and a destroy without force does
/// not wait for it.
#[test]
fn evicted_handles_do_not_count() {
    let mem = backend();
    let options = PoolOptions::new("pool");
    let pool = Pool::connect_mock(mem.clone(), &options).unwrap();
    let [evicted, forgotten] = ["evicted", "forgotten"].map(|label| {
        pool.create_container(&ContainerCreate::new().label(label))
            .unwrap()
    });
    check_an_evicted_handle(&pool, "evicted", evicted, || mem.evict_container_handles());
    // The handles of a pool handle that the servers forgot do not count either.
    let old = pool.open_container("forgotten").unwrap();
    mem.evict_pool_handles();
    assert_eq!(old.probe().unwrap(), Health::PoolHandleGone);
    let pool = Pool::connect_mock(mem.clone(), &options).unwrap();
    let new = pool.open_container("forgotten").unwrap();
    assert_eq!(new.query().unwrap().open_handles, 1);
    new.close(T).unwrap();
    pool.destroy_container(&forgotten.to_string(), false)
        .unwrap();
    drop(old);
}

#[test]
fn pool_query_and_targets() {
    let mem = backend();
    let pool = Pool::connect_mock(mem.clone(), &PoolOptions::new("pool")).unwrap();
    assert_eq!(pool.name(), "pool");
    assert!(!pool.uuid().is_nil());
    assert_eq!(pool.access(), Access::ReadWrite);
    let info = pool.query().unwrap();
    assert_eq!(info.uuid, pool.uuid());
    assert_eq!(info.targets, 8);
    assert!(info.space.nvme.total >= info.space.nvme.free);
    assert!(!info.rebuild.in_progress());
    let t = pool.query_target(0, 0).unwrap();
    assert_eq!(t.state, daos::pool::TargetState::UpIn);
    assert!(pool.query_target(0, 99).unwrap_err().is_not_found());
    assert_ne!(pool.as_raw(), 0);
    let e = Pool::connect_mock(mem.clone(), &PoolOptions::new("missing")).unwrap_err();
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
    assert_eq!(
        e.to_string(),
        "daos_pool_connect(\"missing\") failed: DER_NONEXIST(-1005): The specified entity does not exist"
    );
}

#[test]
fn container_create_routes_and_properties() {
    let mem = backend();
    let pool = Pool::connect_mock(mem.clone(), &PoolOptions::new("pool")).unwrap();
    // Four creation routes.
    let posix_l = pool
        .create_container(
            &ContainerCreate::new()
                .label("posix-l")
                .layout(Layout::Posix)
                .chunk_size(1 << 20)
                .redundancy_factor(0),
        )
        .unwrap();
    let posix_u = pool
        .create_container(&ContainerCreate::new().layout(Layout::Posix))
        .unwrap();
    let plain_l = pool
        .create_container(
            &ContainerCreate::new()
                .label("objs-l")
                .redundancy_factor(1)
                .redundancy_level(RedundancyLevel::Rank),
        )
        .unwrap();
    let plain_u = pool.create_container(&ContainerCreate::new()).unwrap();
    for (op, n) in [
        ("dfs_cont_create_with_label", 1),
        ("dfs_cont_create", 1),
        ("daos_cont_create_with_label", 1),
        ("daos_cont_create2", 1),
    ] {
        assert_eq!(mem.calls(op), n, "{op}");
    }
    assert_eq!(mem.open_container_handles(), 0, "creation does not open");
    // Duplicate label.
    let e = pool
        .create_container(&ContainerCreate::new().label("objs-l"))
        .unwrap_err();
    assert!(e.is_already_exists(), "{e}");
    // Invalid label and POSIX-only fields are refused before any call.
    let before = mem.calls("daos_cont_create_with_label");
    assert!(matches!(
        pool.create_container(&ContainerCreate::new().label("a b")),
        Err(Error::InvalidArgument(_))
    ));
    assert!(matches!(
        pool.create_container(&ContainerCreate::new().chunk_size(1)),
        Err(Error::InvalidArgument(_))
    ));
    assert_eq!(mem.calls("daos_cont_create_with_label"), before);
    // Open by label and by UUID string.
    let c = pool.open_container("objs-l").unwrap();
    assert_eq!(c.uuid(), plain_l);
    assert_eq!(c.name(), "objs-l");
    let by_uuid = pool.open_container(&plain_u.to_string()).unwrap();
    assert_eq!(by_uuid.uuid(), plain_u);
    let props = c.properties().unwrap();
    assert_eq!(props.label.as_deref(), Some("objs-l"));
    assert_eq!(props.layout, Some(Layout::Unknown));
    assert_eq!(props.redundancy_factor, Some(1));
    assert_eq!(props.redundancy_level, Some(1));
    assert_eq!(props.healthy, Some(true));
    assert_eq!(
        props.snapshot_max, None,
        "entries flagged as not set are skipped"
    );
    assert_eq!(mem.open_property_lists(), 0, "every query list is freed");
    let p = pool.open_container("posix-l").unwrap();
    assert_eq!(p.properties().unwrap().layout, Some(Layout::Posix));
    assert_eq!(p.uuid(), posix_l);
    // The unlabelled POSIX container mounts by UUID string.
    let dfs = pool
        .open_container(&posix_u.to_string())
        .unwrap()
        .mount_dfs()
        .unwrap();
    dfs.write("/x", b"1").unwrap();
    // List.
    let names: Vec<String> = pool
        .list_containers()
        .unwrap()
        .into_iter()
        .map(|e| e.label)
        .collect();
    assert!(names.contains(&"posix-l".to_string()));
    assert!(names.contains(&"objs-l".to_string()));
    // Destroy: refused while this process has it open, without a DAOS call.
    let destroys = mem.calls("daos_cont_destroy2");
    match pool.destroy_container("objs-l", true) {
        Err(Error::Busy {
            in_flight,
            open_connections,
            ..
        }) => assert_eq!((in_flight, open_connections), (0, 1)),
        other => panic!("{other:?}"),
    }
    assert_eq!(mem.calls("daos_cont_destroy2"), destroys);
    c.close(T).unwrap();
    drop(c);
    pool.destroy_container("objs-l", false).unwrap();
    assert!(pool.open_container("objs-l").unwrap_err().is_not_found());
    // Non-POSIX container: dfs_mount refuses, nothing stays open.
    let before = mem.open_container_handles();
    let e = pool.open_container(&plain_u.to_string()).unwrap();
    assert!(matches!(
        e.mount_dfs(),
        Err(Error::Dfs {
            op: "dfs_mount",
            ..
        })
    ));
    drop(e);
    drop(by_uuid);
    assert!(mem.open_container_handles() <= before);
}

/// libdfs drops an erasure-code class given for directories when it creates a
/// container, so one that does not fit the pool does no harm.
#[test]
fn an_erasure_code_class_for_directories_is_dropped() {
    let mem = backend();
    let pool = Pool::connect_mock(mem.clone(), &PoolOptions::new("pool")).unwrap();
    // Eight data and two parity shards, on the 8 targets of this backend.
    let spec = |label| {
        ContainerCreate::new()
            .label(label)
            .layout(Layout::Posix)
            .dir_object_class(ObjectClass::EC_8P2G1)
    };
    for (label, spec) in [
        ("ec-dirs", spec("ec-dirs")),
        // The default, and not the class given for everything.
        (
            "rp-files",
            spec("rp-files").object_class(ObjectClass::RP_2G1),
        ),
    ] {
        pool.create_container(&spec).unwrap();
        let dfs = pool.open_container(label).unwrap().mount_dfs().unwrap();
        let dir = format!("/{label}");
        dfs.create_dir(&dir).unwrap();
        assert_eq!(dfs.layout(&dir).unwrap().object_class, ObjectClass::S1);
    }
}

/// A destroy waits for a running creation of the same label, and removes the
/// complete container instead of a part of it.
#[test]
fn destroy_waits_for_a_creation_of_the_same_label() {
    let routes = [
        (Layout::Posix, "dfs_cont_create_with_label"),
        (Layout::Unknown, "daos_cont_create_with_label"),
    ];
    for (layout, call) in routes {
        let mem = backend();
        let pool = Pool::connect_mock(mem.clone(), &PoolOptions::new("pool")).unwrap();
        let spec = ContainerCreate::new().label("busy").layout(layout);
        let other = ContainerCreate::new().label("other").layout(layout);
        pool.create_container(&other).unwrap();
        let pause = mem.pause_next(call);
        // The checks come after the release: a panic before it would leave
        // the scope waiting for the paused thread.
        thread::scope(|s| {
            let created = s.spawn(|| pool.create_container(&spec));
            let entered = pause.wait_entered(T);
            let destroyed = s.spawn(|| pool.destroy_container("busy", true));
            // Another label does not wait.
            let unrelated = pool.destroy_container("other", true);
            thread::sleep(Duration::from_millis(50));
            let waits = !destroyed.is_finished();
            let calls = mem.calls("daos_cont_destroy2");
            pause.release();
            assert!(entered, "{call}");
            unrelated.unwrap();
            created.join().unwrap().unwrap();
            destroyed.join().unwrap().unwrap();
            assert!(waits, "{call}: the destroy waits");
            assert_eq!(calls, 1, "{call}: only the destroy of the other label");
        });
        assert!(pool.open_container("busy").unwrap_err().is_not_found());
    }
}

/// A creation waits for a running destroy of the same label.
#[test]
fn creation_waits_for_a_destroy_of_the_same_label() {
    let mem = backend();
    let pool = Pool::connect_mock(mem.clone(), &PoolOptions::new("pool")).unwrap();
    let spec = ContainerCreate::new().label("again");
    let first = pool.create_container(&spec).unwrap();
    let pause = mem.pause_next("daos_cont_destroy2");
    let second = thread::scope(|s| {
        let destroyed = s.spawn(|| pool.destroy_container("again", true));
        let entered = pause.wait_entered(T);
        let created = s.spawn(|| pool.create_container(&spec));
        // Containers without a label and with another one do not wait.
        let unlabelled = pool.create_container(&ContainerCreate::new());
        let other = pool.create_container(&ContainerCreate::new().label("new"));
        thread::sleep(Duration::from_millis(50));
        let waits = !created.is_finished();
        pause.release();
        assert!(entered);
        unlabelled.unwrap();
        other.unwrap();
        destroyed.join().unwrap().unwrap();
        let second = created.join().unwrap().unwrap();
        assert!(waits, "the creation waits");
        second
    });
    assert_ne!(first, second);
    assert_eq!(pool.open_container("again").unwrap().uuid(), second);
}

/// While a close of the pool waits, a creation and a destroy are refused at
/// once, also when the label is in use by a creation.
#[test]
fn label_waits_do_not_outlast_a_waiting_close() {
    let mem = backend();
    let pool = Pool::connect_mock(mem.clone(), &PoolOptions::new("pool")).unwrap();
    let spec = ContainerCreate::new().label("x");
    let pause = mem.pause_next("daos_cont_create_with_label");
    thread::scope(|s| {
        let created = s.spawn(|| pool.create_container(&spec));
        let entered = pause.wait_entered(T);
        let closed = s.spawn(|| pool.close(Duration::from_secs(2)));
        let closing = || matches!(pool.list_containers(), Err(Error::Closed));
        let start = Instant::now();
        while !closing() && start.elapsed() < T {
            thread::sleep(Duration::from_millis(1));
        }
        let destroyed = s.spawn(|| pool.destroy_container("x", true));
        let again = s.spawn(|| pool.create_container(&spec));
        while !(destroyed.is_finished() && again.is_finished()) && !closed.is_finished() {
            thread::sleep(Duration::from_millis(1));
        }
        let in_time = !closed.is_finished();
        // The close gives up before the creation has ended.
        let closed = closed.join().unwrap();
        pause.release();
        assert!(entered);
        assert!(in_time, "refused while the close waits");
        assert!(matches!(destroyed.join().unwrap(), Err(Error::Closed)));
        assert!(matches!(again.join().unwrap(), Err(Error::Closed)));
        assert!(matches!(closed, Err(Error::Busy { .. })));
        created.join().unwrap().unwrap();
    });
    pool.open_container("x").unwrap();
}

/// Creations of one label run side by side, and one that fails gives the
/// label back.
#[test]
fn creations_of_one_label_do_not_wait_for_each_other() {
    let mem = backend();
    let pool = Pool::connect_mock(mem.clone(), &PoolOptions::new("pool")).unwrap();
    let spec = ContainerCreate::new().label("twice");
    let pause = mem.pause_next("daos_cont_create_with_label");
    thread::scope(|s| {
        let slow = s.spawn(|| pool.create_container(&spec));
        let entered = pause.wait_entered(T);
        let fast = pool.create_container(&spec);
        pause.release();
        assert!(entered);
        fast.unwrap();
        assert!(slow.join().unwrap().unwrap_err().is_already_exists());
    });
    mem.fail_next("daos_cont_create_with_label", -1007);
    assert!(pool.create_container(&spec).unwrap_err().is_no_space());
    pool.destroy_container("twice", false).unwrap();
}

#[test]
fn shared_connection_between_dfs_and_raw_handles() {
    let mem = backend();
    let dfs = Dfs::connect_mock_with(mem.clone(), &ConnectOptions::new("pool", "data")).unwrap();
    let c = cont(&mem, "data");
    let p = Pool::connect_mock(mem.clone(), &PoolOptions::new("pool")).unwrap();
    assert_eq!(mem.open_pool_handles(), 1);
    assert_eq!(mem.open_container_handles(), 1);
    assert_eq!(dfs.container_handle().unwrap().as_raw(), c.as_raw());
    assert_eq!(dfs.pool_handle().unwrap().as_raw(), p.as_raw());
    assert_eq!(c.query().unwrap().open_handles, 1);
    // The container handle of a mount and a container mount of the same key
    // are the same mount.
    let again = c.mount_dfs().unwrap();
    assert_eq!(mem.calls("dfs_mount"), 1);
    again.write("/shared", b"1").unwrap();
    assert_eq!(dfs.read("/shared").unwrap(), b"1");
    // Read-only: separate handles.
    let ro = Container::open_mock(
        mem.clone(),
        &ContainerOptions::new("pool", "data").access(Access::ReadOnly),
    )
    .unwrap();
    assert_eq!(mem.open_pool_handles(), 2);
    assert_eq!(c.query().unwrap().open_handles, 2);
    drop(ro);
    // Pool close refuses while a container is open.
    match p.close(Duration::from_millis(50)) {
        Err(Error::Busy {
            in_flight,
            open_connections,
            ..
        }) => assert_eq!((in_flight, open_connections), (0, 1)),
        other => panic!("{other:?}"),
    }
    // Container close unmounts the DFS mount of the container.
    c.close(T).unwrap();
    assert!(dfs.is_closed());
    assert!(matches!(dfs.read("/shared"), Err(Error::Closed)));
    assert!(matches!(dfs.container_handle(), Err(Error::Closed)));
    p.close(T).unwrap();
    assert!(p.is_closed());
    assert!(matches!(p.query(), Err(Error::Closed)));
    assert_eq!(mem.open_mounts(), 0);
    assert_eq!(mem.open_pool_handles(), 0);
}

#[test]
fn snapshots_unnamed() {
    let mem = backend();
    let c = cont(&mem, "snaps");
    let a = c.create_snapshot().unwrap();
    let b = c.create_snapshot().unwrap();
    assert!(b.epoch > a.epoch);
    let list = c.list_snapshots().unwrap();
    assert_eq!(list, vec![a, b]);
    assert_eq!(c.query().unwrap().snapshots, 2);
    c.destroy_snapshot(a.epoch).unwrap();
    assert_eq!(c.list_snapshots().unwrap(), vec![b]);
    assert!(c.destroy_snapshot(a.epoch).unwrap_err().is_not_found());
}

// -- objects ------------------------------------------------------------------

#[test]
fn single_values_probe_and_too_small() {
    let mem = backend();
    let c = cont(&mem, "objs");
    let o = c
        .object(oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    assert_eq!(o.get_single_vec(None, b"d", b"a").unwrap(), None, "absent");
    assert_eq!(o.single_size(None, b"d", b"a").unwrap(), None);
    o.put_single(None, b"d", b"a", b"hello").unwrap();
    assert_eq!(o.single_size(None, b"d", b"a").unwrap(), Some(5));
    let mut big = [0u8; 16];
    assert_eq!(o.get_single(None, b"d", b"a", &mut big).unwrap(), Some(5));
    assert_eq!(&big[..5], b"hello");
    let mut small = [0u8; 2];
    match o.get_single(None, b"d", b"a", &mut small) {
        Err(Error::BufferTooSmall { needed, .. }) => assert_eq!(needed, 5),
        other => panic!("{other:?}"),
    }
    // Empty destination is a size probe.
    let fetches = mem.calls("daos_obj_fetch");
    match o.get_single(None, b"d", b"a", &mut []) {
        Err(Error::BufferTooSmall { needed, .. }) => assert_eq!(needed, 5),
        other => panic!("{other:?}"),
    }
    assert_eq!(o.get_single(None, b"d", b"zz", &mut []).unwrap(), None);
    assert_eq!(mem.calls("daos_obj_fetch") - fetches, 2);
    let big_value = vec![7u8; 1 << 20];
    o.put_single(None, b"d", b"big", &big_value).unwrap();
    assert_eq!(
        o.get_single_vec(None, b"d", b"big").unwrap().unwrap(),
        big_value
    );
    // Empty keys and empty values are refused before any call.
    let updates = mem.calls("daos_obj_update");
    assert!(matches!(
        o.put_single(None, b"", b"a", b"x"),
        Err(Error::InvalidArgument(_))
    ));
    assert!(matches!(
        o.put_single(None, b"d", b"a", b""),
        Err(Error::InvalidArgument(_))
    ));
    assert_eq!(mem.calls("daos_obj_update"), updates);
}

#[test]
fn multi_akey_records_and_conditions() {
    let mem = backend();
    let c = cont(&mem, "objs");
    let o = c
        .object(oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    let data: Vec<u8> = (0..64u8).collect();
    let recxs = [Recx::new(0, 8), Recx::new(100, 8)];
    o.update(b"dk")
        .single(b"meta", b"m1")
        .records(b"rec", 4, &recxs, &data)
        .cond(Cond::DKEY_INSERT)
        .execute()
        .unwrap();
    // Insert again: DER_EXIST.
    let e = o
        .update(b"dk")
        .single(b"meta", b"m2")
        .cond(Cond::DKEY_INSERT)
        .execute()
        .unwrap_err();
    assert!(e.is_already_exists(), "{e}");
    let mut meta = [0u8; 8];
    let mut back = vec![0u8; 64];
    let out = o
        .fetch(b"dk")
        .single(b"meta", &mut meta)
        .records(b"rec", 4, &recxs, &mut back)
        .execute()
        .unwrap();
    assert_eq!(out.sizes(), &[2, 4]);
    assert_eq!(&meta[..2], b"m1");
    assert_eq!(back, data);
    // Holes keep the buffer's content.
    let mut hole = vec![0xAAu8; 16];
    o.read_records(None, b"dk", b"rec", 4, 50, &mut hole)
        .unwrap();
    assert!(hole.iter().all(|b| *b == 0xAA));
    // Conditional fetch of a missing dkey.
    let mut x = [0u8; 4];
    let e = o
        .fetch(b"none")
        .single(b"meta", &mut x)
        .cond(Cond::DKEY_FETCH)
        .execute()
        .unwrap_err();
    assert!(e.is_not_found());
    // Size mismatch is refused before the call.
    assert!(matches!(
        o.update(b"dk")
            .records(b"rec", 4, &recxs, &data[..63])
            .execute(),
        Err(Error::InvalidArgument(_))
    ));
    // Mixing empty and non-empty destinations is refused.
    let mut e1: [u8; 0] = [];
    let mut e2 = [0u8; 4];
    assert!(matches!(
        o.fetch(b"dk")
            .single(b"meta", &mut e1)
            .single(b"meta", &mut e2)
            .execute(),
        Err(Error::InvalidArgument(_))
    ));
    // Punch akeys, dkeys, object.
    o.punch_akeys(None, b"dk", &[b"meta"]).unwrap();
    assert_eq!(o.single_size(None, b"dk", b"meta").unwrap(), None);
    o.punch_dkeys(None, &[b"dk"]).unwrap();
    assert_eq!(o.dkeys().unwrap().count(), 0);
    o.put_single(None, b"a", b"b", b"c").unwrap();
    o.punch(None).unwrap();
    assert_eq!(o.dkeys().unwrap().count(), 0);
}

#[test]
fn integer_keys_from_odd_aligned_slices() {
    let mem = backend();
    let c = cont(&mem, "objs");
    let o = c
        .object(oid(&c, ObjectType::MultiUint64), OpenMode::ReadWrite)
        .unwrap();
    let mut storage = [0u8; 32];
    for k in 1..=5u64 {
        storage[1..9].copy_from_slice(&u64_key(k));
        storage[11..19].copy_from_slice(&u64_key(k * 10));
        // The backend asserts that integer keys arrive aligned.
        o.put_single(None, &storage[1..9], &storage[11..19], b"v")
            .unwrap();
        o.write_records(None, &storage[1..9], &u64_key(7), 1, k * 3, b"r")
            .unwrap();
    }
    storage[3..11].copy_from_slice(&u64_key(3));
    assert_eq!(
        o.get_single_vec(None, &storage[3..11], &u64_key(30))
            .unwrap(),
        Some(b"v".to_vec())
    );
    o.punch_akeys(None, &storage[3..11], &[&storage[11..19]])
        .unwrap();
    assert!(matches!(
        o.put_single(None, b"short", &u64_key(1), b"v"),
        Err(Error::InvalidArgument(_))
    ));
    let mut keys: Vec<u64> = o
        .dkeys()
        .unwrap()
        .map(|k| key_u64(&k.unwrap()).unwrap())
        .collect();
    keys.sort();
    assert_eq!(keys, [1, 2, 3, 4, 5]);
    assert_eq!(o.max_dkey_u64(None).unwrap(), Some(5));
    let r = o
        .query_key(None, KeyQuery::dkey(Extreme::Min).akey(KeyLevel::Find))
        .unwrap()
        .unwrap();
    assert_eq!(r.dkey, 1);
    assert_eq!(r.akey, Some(7));
    assert_eq!(o.max_recx(None, 5, 7).unwrap(), Some(Recx::new(15, 1)));
    // akeys of an odd-aligned integer dkey, with and without a transaction.
    storage[5..13].copy_from_slice(&u64_key(4));
    let mut akeys: Vec<u64> = o
        .akeys(&storage[5..13])
        .unwrap()
        .map(|k| key_u64(&k.unwrap()).unwrap())
        .collect();
    akeys.sort();
    assert_eq!(akeys, [7, 40]);
    let tx = c.tx(TxMode::ReadOnly).unwrap();
    assert_eq!(o.akeys_in(&tx, &storage[5..13]).unwrap().count(), 2);
    drop(tx);
    // punch_dkeys with odd-aligned keys.
    storage[13..21].copy_from_slice(&u64_key(2));
    storage[21..29].copy_from_slice(&u64_key(5));
    o.punch_dkeys(None, &[&storage[13..21], &storage[21..29]])
        .unwrap();
    let mut keys: Vec<u64> = o
        .dkeys()
        .unwrap()
        .map(|k| key_u64(&k.unwrap()).unwrap())
        .collect();
    keys.sort();
    assert_eq!(keys, [1, 3, 4]);
    // Hashed object types refuse query_key.
    let h = c
        .object(oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    assert!(matches!(
        h.max_dkey_u64(None),
        Err(Error::InvalidArgument(_))
    ));
    let empty = c
        .object(oid(&c, ObjectType::DkeyUint64), OpenMode::ReadWrite)
        .unwrap();
    assert_eq!(empty.max_dkey_u64(None).unwrap(), None);
}

/// An object of an explicit class.
fn oid_of(c: &Container, ty: ObjectType, class: ObjectClass) -> ObjectId {
    c.oid_allocator()
        .next(ty, class, ClassHints::default())
        .unwrap()
}

/// `RP_XSF`: one group whose number of replicas the id does not show.
fn rp_xsf() -> ObjectClass {
    ObjectClass::from_id(80)
}

/// `RP_2G2`: two groups of two replicas.
fn rp_2g2() -> ObjectClass {
    ObjectClass::from_id((8 << 24) | 2)
}

fn queries(mem: &MemDaos) -> u64 {
    mem.calls("daos_obj_query_key")
}

/// The change of the counters of `daos_obj_query_key` and
/// `daos_tx_hdl2epoch` over `f`, and what `f` returned.
fn counted<T>(mem: &MemDaos, f: impl FnOnce() -> T) -> ((u64, u64), T) {
    let before = (queries(mem), mem.calls("daos_tx_hdl2epoch"));
    let r = f();
    let after = (queries(mem), mem.calls("daos_tx_hdl2epoch"));
    ((after.0 - before.0, after.1 - before.1), r)
}

fn unsupported<T: std::fmt::Debug>(r: &Result<T, Error>) -> bool {
    matches!(r, Err(Error::Unsupported { .. }))
}

#[test]
fn key_queries_that_find_nothing() {
    let mem = backend();
    let c = cont(&mem, "objs");
    let o = c
        .object(oid(&c, ObjectType::MultiUint64), OpenMode::ReadWrite)
        .unwrap();
    o.write_records(None, &u64_key(5), &u64_key(3), 1, 10, b"abcd")
        .unwrap();
    let both = |which, d, a| {
        KeyQuery::dkey(which)
            .with_dkey(KeyLevel::Given(d))
            .akey(KeyLevel::Given(a))
            .recx(true)
    };
    for which in [Extreme::Max, Extreme::Min] {
        // An akey that is not there, then a dkey that is not there.
        for (d, a) in [(5, 4), (6, 3)] {
            let (n, r) = counted(&mem, || o.query_key(None, both(which, d, a)));
            assert_eq!((n, r.unwrap()), ((1, 0), None));
        }
        // The dkey is looked for and none holds the akey.
        let q = KeyQuery::dkey(which).akey(KeyLevel::Given(4)).recx(true);
        let (n, r) = counted(&mem, || o.query_key(None, q));
        assert_eq!((n, r.unwrap()), ((1, 0), None));
    }
    let (n, r) = counted(&mem, || o.max_recx(None, 5, 4));
    assert_eq!((n, r.unwrap()), ((1, 0), None));
    let (n, r) = counted(&mem, || o.max_recx(None, 6, 3));
    assert_eq!((n, r.unwrap()), ((1, 0), None));
    assert_eq!(o.max_recx(None, 5, 3).unwrap(), Some(Recx::new(10, 4)));

    // An object without any dkey.
    let empty = c
        .object(oid(&c, ObjectType::MultiUint64), OpenMode::ReadWrite)
        .unwrap();
    let (n, r) = counted(&mem, || empty.max_dkey_u64(None));
    assert_eq!((n, r.unwrap()), ((1, 0), None));
    for q in [
        KeyQuery::dkey(Extreme::Min),
        KeyQuery::dkey(Extreme::Max).akey(KeyLevel::Find),
        KeyQuery::dkey(Extreme::Min).akey(KeyLevel::Find),
    ] {
        let (n, r) = counted(&mem, || empty.query_key(None, q));
        assert_eq!((n, r.unwrap()), ((1, 0), None), "{q:?}");
    }

    // The key 0 is a key.
    let zero = c
        .object(oid(&c, ObjectType::MultiUint64), OpenMode::ReadWrite)
        .unwrap();
    zero.write_records(None, &u64_key(0), &u64_key(3), 1, 4, b"ab")
        .unwrap();
    assert_eq!(zero.max_dkey_u64(None).unwrap(), Some(0));
    let r = zero
        .query_key(None, KeyQuery::dkey(Extreme::Min))
        .unwrap()
        .unwrap();
    assert_eq!((r.dkey, r.akey, r.recx), (0, None, None));
    assert_eq!(zero.max_recx(None, 0, 3).unwrap(), Some(Recx::new(4, 2)));
}

#[test]
fn given_akey_without_extent_does_not_narrow() {
    let mem = backend();
    let c = cont(&mem, "objs");
    let o = c
        .object(oid(&c, ObjectType::MultiUint64), OpenMode::ReadWrite)
        .unwrap();
    for d in [5u64, 9] {
        o.put_single(None, &u64_key(d), &u64_key(3), b"v").unwrap();
    }
    o.write_records(None, &u64_key(7), &u64_key(4), 1, 2, b"ab")
        .unwrap();
    for (which, dkey) in [(Extreme::Max, 9), (Extreme::Min, 5)] {
        let q = KeyQuery::dkey(which).akey(KeyLevel::Given(4));
        let (n, r) = counted(&mem, || o.query_key(None, q));
        let r = r.unwrap().unwrap();
        assert_eq!(n, (1, 0));
        assert_eq!((r.dkey, r.akey, r.recx), (dkey, Some(4), None));
        let (n, r) = counted(&mem, || o.query_key(None, q.recx(true)));
        let r = r.unwrap().unwrap();
        assert_eq!(n, (1, 0));
        assert_eq!(
            (r.dkey, r.akey, r.recx),
            (7, Some(4), Some(Recx::new(2, 2)))
        );
    }
}

#[test]
fn key_queries_follow_the_allow_list() {
    let mem = backend();
    let c = cont(&mem, "objs");
    let object = |class: ObjectClass, dkeys: &[u64]| {
        let o = c
            .object(
                oid_of(&c, ObjectType::MultiUint64, class),
                OpenMode::ReadWrite,
            )
            .unwrap();
        for d in dkeys {
            o.write_records(None, &u64_key(*d), &u64_key(3), 1, 4, b"ab")
                .unwrap();
        }
        o
    };
    // Every query that looks for the dkey, by row of the table.
    let finds = || {
        let mut v = Vec::new();
        for which in [Extreme::Max, Extreme::Min] {
            let d = KeyQuery::dkey(which);
            v.push(d);
            v.push(d.akey(KeyLevel::Given(3)));
            v.push(d.akey(KeyLevel::Given(3)).recx(true));
            v.push(d.akey(KeyLevel::Find));
        }
        v
    };
    let given = |which, recx: bool| {
        KeyQuery::dkey(which)
            .with_dkey(KeyLevel::Given(5))
            .akey(KeyLevel::Given(3))
            .recx(recx)
    };
    // Refused on every object.
    let never = || {
        let mut v = Vec::new();
        for which in [Extreme::Max, Extreme::Min] {
            let under = KeyQuery::dkey(which)
                .with_dkey(KeyLevel::Given(5))
                .akey(KeyLevel::Find);
            v.push(under);
            v.push(under.recx(true));
            v.push(KeyQuery::dkey(which).akey(KeyLevel::Find).recx(true));
        }
        v
    };
    let passes = |o: &daos::obj::Object, tx: Option<&daos::tx::Tx<'_>>, q: KeyQuery| {
        let (n, r) = counted(&mem, || o.query_key(tx, q));
        assert_eq!(n, (1, 0), "{q:?}");
        r.unwrap_or_else(|e| panic!("{q:?}: {e}"))
    };
    let refused = |o: &daos::obj::Object, tx: Option<&daos::tx::Tx<'_>>, q: KeyQuery| {
        let (n, r) = counted(&mem, || o.query_key(tx, q));
        assert!(unsupported(&r), "{q:?}: {r:?}");
        assert_eq!(n, (0, 0), "{q:?}");
    };

    let one_group = [
        ObjectClass::S1,
        ObjectClass::RP_2G1,
        ObjectClass::RP_3G1,
        rp_xsf(),
    ];
    for class in one_group {
        let o = object(class, &[5]);
        for q in finds() {
            let r = passes(&o, None, q).unwrap();
            assert_eq!(r.dkey, 5, "{class:?} {q:?}");
        }
        for which in [Extreme::Max, Extreme::Min] {
            let r = passes(&o, None, given(which, true)).unwrap();
            assert_eq!(r.recx, Some(Recx::new(4, 2)));
        }
        for q in never() {
            refused(&o, None, q);
        }
        let (n, r) = counted(&mem, || o.max_dkey_u64(None));
        assert_eq!((n, r.unwrap()), ((1, 0), Some(5)), "{class:?}");
        let (n, r) = counted(&mem, || o.max_recx(None, 5, 3));
        assert_eq!((n, r.unwrap()), ((1, 0), Some(Recx::new(4, 2))));
        // Without dkeys, with the only key 0, with the only key 5.
        assert_eq!(object(class, &[]).max_dkey_u64(None).unwrap(), None);
        assert_eq!(object(class, &[0]).max_dkey_u64(None).unwrap(), Some(0));
        let min = passes(&o, None, KeyQuery::dkey(Extreme::Min)).unwrap();
        assert_eq!(min.dkey, 5);
    }

    for class in [rp_2g2(), ObjectClass::SX] {
        let o = object(class, &[5]);
        for q in finds() {
            refused(&o, None, q);
        }
        let (n, r) = counted(&mem, || o.max_dkey_u64(None));
        assert!(unsupported(&r) && n == (0, 0), "{class:?}: {r:?}");
        for which in [Extreme::Max, Extreme::Min] {
            let r = passes(&o, None, given(which, true)).unwrap();
            assert_eq!(r.recx, Some(Recx::new(4, 2)));
        }
        assert_eq!(o.max_recx(None, 5, 3).unwrap(), Some(Recx::new(4, 2)));
        for q in never() {
            refused(&o, None, q);
        }
    }

    let ec = object(ObjectClass::EC_2P1G1, &[5]);
    for q in finds() {
        refused(&ec, None, q);
    }
    let (n, r) = counted(&mem, || ec.max_dkey_u64(None));
    assert!(unsupported(&r) && n == (0, 0), "{r:?}");
    let r = passes(&ec, None, given(Extreme::Max, true)).unwrap();
    assert_eq!(r.recx, Some(Recx::new(4, 2)));
    refused(&ec, None, given(Extreme::Min, true));
    assert_eq!(ec.max_recx(None, 5, 3).unwrap(), Some(Recx::new(4, 2)));
    for q in never() {
        refused(&ec, None, q);
    }

    // Transactions. One group with more than two shards, or with a number
    // the id does not show: the dkey is looked for without a transaction
    // or in a snapshot transaction only.
    for class in [ObjectClass::RP_3G1, rp_xsf()] {
        let o = object(class, &[5]);
        let snapshot = c.create_snapshot().unwrap();
        o.write_records(None, &u64_key(9), &u64_key(3), 1, 4, b"ab")
            .unwrap();
        for mode in [TxMode::ReadOnly, TxMode::ReadWrite] {
            let tx = c.tx(mode).unwrap();
            for round in 0..2 {
                for q in finds() {
                    refused(&o, Some(&tx), q);
                }
                let (n, r) = counted(&mem, || o.max_dkey_u64(Some(&tx)));
                assert!(unsupported(&r) && n == (0, 0), "{class:?}: {r:?}");
                // A given dkey is asked in any transaction.
                for which in [Extreme::Max, Extreme::Min] {
                    passes(&o, Some(&tx), given(which, true)).unwrap();
                }
                let (n, r) = counted(&mem, || o.max_recx(Some(&tx), 5, 3));
                assert_eq!((n, r.unwrap()), ((1, 0), Some(Recx::new(4, 2))));
                if round == 0 {
                    // A fetch through the transaction changes nothing.
                    let mut buf = [0u8; 2];
                    o.read_records(Some(&tx), &u64_key(5), &u64_key(3), 1, 4, &mut buf)
                        .unwrap();
                }
            }
            tx.close().unwrap();
        }
        let tx = c.snapshot_tx(snapshot.epoch).unwrap();
        for q in finds() {
            let r = passes(&o, Some(&tx), q).unwrap();
            assert_eq!(r.dkey, 5, "{class:?} {q:?}");
        }
        let (n, r) = counted(&mem, || o.max_dkey_u64(Some(&tx)));
        assert_eq!((n, r.unwrap()), ((1, 0), Some(5)));
        tx.close().unwrap();
        // The two handles are told apart: without the transaction the key
        // written after the snapshot is the largest.
        assert_eq!(o.max_dkey_u64(None).unwrap(), Some(9));
    }
    for class in [ObjectClass::S1, ObjectClass::RP_2G1] {
        let o = object(class, &[5]);
        let tx = c.tx(TxMode::ReadOnly).unwrap();
        for q in finds() {
            let r = passes(&o, Some(&tx), q).unwrap();
            assert_eq!(r.dkey, 5, "{class:?} {q:?}");
        }
        let (n, r) = counted(&mem, || o.max_dkey_u64(Some(&tx)));
        assert_eq!((n, r.unwrap()), ((1, 0), Some(5)));
        tx.close().unwrap();
    }
}

/// A short binary akey.
const BYTE_AKEY: [u8; 3] = [0x00, 0x01, b'a'];

/// Dkey 5 holds records 10..14 under [`BYTE_AKEY`], dkey 7 records 3..5
/// and 40..46, dkey 9 only another akey.
fn extent_tree(c: &Container, class: ObjectClass) -> daos::obj::Object {
    let o = c
        .object(
            oid_of(c, ObjectType::DkeyUint64, class),
            OpenMode::ReadWrite,
        )
        .unwrap();
    o.write_records(None, &u64_key(5), &BYTE_AKEY, 1, 10, b"abcd")
        .unwrap();
    o.write_records(None, &u64_key(7), &BYTE_AKEY, 1, 3, b"ab")
        .unwrap();
    o.write_records(None, &u64_key(7), &BYTE_AKEY, 1, 40, b"abcdef")
        .unwrap();
    o.put_single(None, &u64_key(9), b"other", b"v").unwrap();
    o.write_records(None, &u64_key(7), b"second", 1, 900, b"zz")
        .unwrap();
    o
}

#[test]
fn record_extent_of_a_byte_akey() {
    let mem = backend();
    let c = cont(&mem, "objs");
    let o = extent_tree(&c, ObjectClass::S1);
    let q = |which, dkey| o.query_recx(None, which, dkey, &BYTE_AKEY).unwrap();
    // Dkey 9 does not hold the akey and is passed over.
    assert_eq!(q(Extreme::Max, KeyLevel::Find), Some((7, Recx::new(40, 6))));
    assert_eq!(q(Extreme::Min, KeyLevel::Find), Some((5, Recx::new(10, 4))));
    assert_eq!(
        q(Extreme::Max, KeyLevel::Given(7)),
        Some((7, Recx::new(40, 6)))
    );
    assert_eq!(
        q(Extreme::Min, KeyLevel::Given(7)),
        Some((7, Recx::new(3, 2)))
    );
}

#[test]
fn record_extent_absent_cases() {
    let mem = backend();
    let c = cont(&mem, "objs");
    let o = extent_tree(&c, ObjectClass::S1);
    let find = KeyLevel::Find;
    for which in [Extreme::Max, Extreme::Min] {
        // An akey no dkey holds; a dkey that is not there; a dkey without
        // the akey; an akey that holds a single value.
        let (n, r) = counted(&mem, || o.query_recx(None, which, find, b"none"));
        assert_eq!((n, r.unwrap()), ((1, 0), None));
        for (dkey, akey) in [(6u64, &BYTE_AKEY[..]), (9, &BYTE_AKEY[..]), (9, b"other")] {
            let (n, r) = counted(&mem, || {
                o.query_recx(None, which, KeyLevel::Given(dkey), akey)
            });
            assert_eq!((n, r.unwrap()), ((1, 0), None), "{dkey} {akey:?}");
        }
        let (n, r) = counted(&mem, || o.query_recx(None, which, find, b"other"));
        assert_eq!((n, r.unwrap()), ((1, 0), None));
    }
    // An object without any dkey; the key 0 is a key.
    let empty = c
        .object(oid(&c, ObjectType::DkeyUint64), OpenMode::ReadWrite)
        .unwrap();
    let zero = c
        .object(oid(&c, ObjectType::DkeyUint64), OpenMode::ReadWrite)
        .unwrap();
    zero.write_records(None, &u64_key(0), &BYTE_AKEY, 1, 4, b"ab")
        .unwrap();
    for which in [Extreme::Max, Extreme::Min] {
        let (n, r) = counted(&mem, || empty.query_recx(None, which, find, &BYTE_AKEY));
        assert_eq!((n, r.unwrap()), ((1, 0), None));
        assert_eq!(
            zero.query_recx(None, which, find, &BYTE_AKEY).unwrap(),
            Some((0, Recx::new(4, 2)))
        );
    }
    // Refused before any call.
    let (n, r) = counted(&mem, || o.query_recx(None, Extreme::Max, find, b""));
    assert!(matches!(r, Err(Error::InvalidArgument(_))) && n == (0, 0));
    let hashed = c
        .object(oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    let (n, r) = counted(&mem, || {
        hashed.query_recx(None, Extreme::Max, find, &BYTE_AKEY)
    });
    assert!(matches!(r, Err(Error::InvalidArgument(_))) && n == (0, 0));
    // Integer akeys: 8 bytes, from any address.
    let multi = c
        .object(oid(&c, ObjectType::MultiUint64), OpenMode::ReadWrite)
        .unwrap();
    multi
        .write_records(None, &u64_key(5), &u64_key(3), 1, 4, b"ab")
        .unwrap();
    let (n, r) = counted(&mem, || {
        multi.query_recx(None, Extreme::Max, find, &BYTE_AKEY)
    });
    assert!(matches!(r, Err(Error::InvalidArgument(_))) && n == (0, 0));
    let mut storage = [0u8; 16];
    storage[1..9].copy_from_slice(&u64_key(3));
    assert_eq!(
        multi
            .query_recx(None, Extreme::Max, find, &storage[1..9])
            .unwrap(),
        Some((5, Recx::new(4, 2)))
    );
    // Types whose records the servers keep directly under the dkey.
    for ty in [
        ObjectType::KvUint64,
        ObjectType::Array,
        ObjectType::ArrayAttr,
        ObjectType::ArrayByte,
    ] {
        let flat = c.object(oid(&c, ty), OpenMode::ReadWrite).unwrap();
        for dkey in [find, KeyLevel::Given(1)] {
            let (n, r) = counted(&mem, || flat.query_recx(None, Extreme::Max, dkey, b"0"));
            assert!(unsupported(&r) && n == (0, 0), "{ty:?}: {r:?}");
        }
    }
}

#[test]
fn record_extent_follows_the_allow_list() {
    let mem = backend();
    let c = cont(&mem, "objs");
    let forms = [
        (Extreme::Max, KeyLevel::Find),
        (Extreme::Min, KeyLevel::Find),
        (Extreme::Max, KeyLevel::Given(7)),
        (Extreme::Min, KeyLevel::Given(7)),
    ];
    let run = |o: &daos::obj::Object, tx: Option<&daos::tx::Tx<'_>>, pass: [bool; 4]| {
        for ((which, dkey), pass) in forms.into_iter().zip(pass) {
            let (n, r) = counted(&mem, || o.query_recx(tx, which, dkey, &BYTE_AKEY));
            if pass {
                assert!(r.unwrap().is_some(), "{which:?} {dkey:?}");
                assert_eq!(n, (1, 0), "{which:?} {dkey:?}");
            } else {
                assert!(unsupported(&r), "{which:?} {dkey:?}: {r:?}");
                assert_eq!(n, (0, 0), "{which:?} {dkey:?}");
            }
        }
    };
    let all = [true; 4];
    let given = [false, false, true, true];
    for class in [
        ObjectClass::S1,
        ObjectClass::RP_2G1,
        ObjectClass::RP_3G1,
        rp_xsf(),
    ] {
        run(&extent_tree(&c, class), None, all);
    }
    for class in [rp_2g2(), ObjectClass::SX] {
        run(&extent_tree(&c, class), None, given);
    }
    run(
        &extent_tree(&c, ObjectClass::EC_2P1G1),
        None,
        [false, false, true, false],
    );
    // In a transaction.
    let snapshot_of = |o: &daos::obj::Object| {
        let s = c.create_snapshot().unwrap();
        // Written after the snapshot: not seen through it.
        o.write_records(None, &u64_key(8), &BYTE_AKEY, 1, 0, b"a")
            .unwrap();
        c.snapshot_tx(s.epoch).unwrap()
    };
    for class in [ObjectClass::RP_3G1, rp_xsf()] {
        let o = extent_tree(&c, class);
        let tx = c.tx(TxMode::ReadOnly).unwrap();
        run(&o, Some(&tx), given);
        tx.close().unwrap();
        let tx = snapshot_of(&o);
        run(&o, Some(&tx), all);
        tx.close().unwrap();
    }
    for class in [ObjectClass::S1, ObjectClass::RP_2G1] {
        let o = extent_tree(&c, class);
        let tx = c.tx(TxMode::ReadOnly).unwrap();
        run(&o, Some(&tx), all);
        tx.close().unwrap();
    }
}

#[test]
fn record_extent_and_transactions() {
    let mem = backend();
    let c = cont(&mem, "objs");
    let o = c
        .object(oid(&c, ObjectType::DkeyUint64), OpenMode::ReadWrite)
        .unwrap();
    let dkey = u64_key(5);
    let largest = |tx: Option<&daos::tx::Tx<'_>>| {
        o.query_recx(tx, Extreme::Max, KeyLevel::Given(5), &BYTE_AKEY)
            .unwrap()
            .map(|(_, r)| r)
    };
    o.write_records(None, &dkey, &BYTE_AKEY, 1, 0, b"abcd")
        .unwrap();
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    o.write_records(Some(&tx), &dkey, &BYTE_AKEY, 1, 10, b"abcd")
        .unwrap();
    // A transaction does not see its own writes; nobody else does either.
    assert_eq!(largest(Some(&tx)), Some(Recx::new(0, 4)));
    assert_eq!(largest(None), Some(Recx::new(0, 4)));
    tx.commit().unwrap();
    assert_eq!(largest(None), Some(Recx::new(10, 4)));
    // A committed transaction is refused before any call.
    let n = queries(&mem);
    assert!(o
        .query_recx(Some(&tx), Extreme::Max, KeyLevel::Given(5), &BYTE_AKEY)
        .is_err());
    assert_eq!(queries(&mem), n);
    tx.close().unwrap();
    // The transaction reaches the library: a snapshot answers for itself.
    let s = c.create_snapshot().unwrap();
    o.write_records(None, &dkey, &BYTE_AKEY, 1, 20, b"abcd")
        .unwrap();
    let tx = c.snapshot_tx(s.epoch).unwrap();
    assert_eq!(largest(Some(&tx)), Some(Recx::new(10, 4)));
    assert_eq!(largest(None), Some(Recx::new(20, 4)));
    tx.close().unwrap();
}

fn not_found<T: std::fmt::Debug>(r: &Result<T, Error>) -> bool {
    matches!(r, Err(e) if e.is_not_found() && e.class() == daos::ErrorClass::NotFound)
}

fn has(o: &daos::obj::Object, dkey: &[u8], akey: &[u8]) -> bool {
    o.get_single_vec(None, dkey, akey).unwrap().is_some()
}

#[test]
fn conditional_punch_of_a_dkey() {
    let mem = backend();
    let c = cont(&mem, "objs");
    let o = c
        .object(oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    for d in [&b"d1"[..], b"d2"] {
        o.put_single(None, d, b"a", b"v").unwrap();
    }
    o.punch_dkey_with(None, Cond::PUNCH, b"d1").unwrap();
    assert!(!has(&o, b"d1", b"a") && has(&o, b"d2", b"a"));
    // A dkey that is not there: the error of the library, nothing changed.
    let r = o.punch_dkey_with(None, Cond::PUNCH, b"d1");
    assert!(not_found(&r), "{r:?}");
    let r = o.punch_dkey_with(None, Cond::PUNCH, b"never");
    assert!(not_found(&r), "{r:?}");
    assert!(has(&o, b"d2", b"a"));
    // Without the condition a missing dkey is fine.
    o.punch_dkey_with(None, Cond::NONE, b"never").unwrap();
    o.punch_dkey_with(None, Cond::NONE, b"d2").unwrap();
    assert!(!has(&o, b"d2", b"a"));
}

#[test]
fn conditional_punch_of_akeys() {
    let mem = backend();
    let c = cont(&mem, "objs");
    let o = c
        .object(oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    for a in [&b"a"[..], b"b", b"c", b"present"] {
        o.put_single(None, b"d", a, b"v").unwrap();
    }
    // One akey of the list is missing: nothing is punched.
    let r = o.punch_akeys_with(None, Cond::PUNCH, b"d", &[b"present", b"missing"]);
    assert!(not_found(&r), "{r:?}");
    assert!(has(&o, b"d", b"present"));
    o.punch_akeys_with(None, Cond::PUNCH, b"d", &[b"a", b"b"])
        .unwrap();
    assert!(!has(&o, b"d", b"a") && !has(&o, b"d", b"b"));
    assert!(has(&o, b"d", b"c"));
    // An empty list makes no call.
    let n = mem.calls("daos_obj_punch_akeys");
    o.punch_akeys_with(None, Cond::PUNCH, b"d", &[]).unwrap();
    assert_eq!(mem.calls("daos_obj_punch_akeys"), n);
    // A dkey that is not there.
    let r = o.punch_akeys_with(None, Cond::PUNCH, b"none", &[b"a"]);
    assert!(not_found(&r), "{r:?}");
    o.punch_akeys_with(None, Cond::NONE, b"none", &[b"a"])
        .unwrap();
}

#[test]
fn conditional_punch_in_a_transaction() {
    let mem = backend();
    let c = cont(&mem, "objs");
    let o = c
        .object(oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    o.put_single(None, b"d1", b"a1", b"v").unwrap();
    o.put_single(None, b"k", b"a1", b"v").unwrap();
    o.put_single(None, b"k", b"keep", b"v").unwrap();
    // A key that was committed before: punched with the transaction.
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    o.punch_dkey_with(Some(&tx), Cond::PUNCH, b"d1").unwrap();
    o.punch_akeys_with(Some(&tx), Cond::PUNCH, b"k", &[b"a1"])
        .unwrap();
    // The transaction does not read its own punch back, nor does anybody
    // else see it before the commit.
    let inside = |d: &[u8], a: &[u8]| o.get_single_vec(Some(&tx), d, a).unwrap();
    assert_eq!(inside(b"d1", b"a1").as_deref(), Some(&b"v"[..]));
    assert_eq!(inside(b"k", b"a1").as_deref(), Some(&b"v"[..]));
    assert!(has(&o, b"d1", b"a1") && has(&o, b"k", b"a1"));
    tx.commit().unwrap();
    tx.close().unwrap();
    assert!(!has(&o, b"d1", b"a1") && !has(&o, b"k", b"a1"));
    assert!(has(&o, b"k", b"keep"));
    // A key first written in the same transaction is not found: the check
    // reads committed data. The transaction stays open.
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    o.put_single(Some(&tx), b"d2", b"a", b"v").unwrap();
    let r = o.punch_dkey_with(Some(&tx), Cond::PUNCH, b"d2");
    assert!(not_found(&r), "{r:?}");
    o.put_single(Some(&tx), b"k", b"a2", b"v").unwrap();
    let r = o.punch_akeys_with(Some(&tx), Cond::PUNCH, b"k", &[b"a2"]);
    assert!(not_found(&r), "{r:?}");
    tx.commit().unwrap();
    tx.close().unwrap();
    assert!(has(&o, b"d2", b"a") && has(&o, b"k", b"a2"));
}

#[test]
fn punch_conditions_are_checked_first() {
    let mem = backend();
    let c = cont(&mem, "objs");
    let o = c
        .object(oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    o.put_single(None, b"d", b"a", b"v").unwrap();
    let calls = || {
        (
            mem.calls("daos_obj_punch_dkeys"),
            mem.calls("daos_obj_punch_akeys"),
        )
    };
    let before = calls();
    for cond in [Cond::DKEY_INSERT, Cond::PUNCH | Cond::AKEY_FETCH] {
        assert!(matches!(
            o.punch_dkey_with(None, cond, b"d"),
            Err(Error::InvalidArgument(_))
        ));
        assert!(matches!(
            o.punch_akeys_with(None, cond, b"d", &[b"a"]),
            Err(Error::InvalidArgument(_))
        ));
        // Also for a list without keys.
        assert!(matches!(
            o.punch_akeys_with(None, cond, b"d", &[]),
            Err(Error::InvalidArgument(_))
        ));
    }
    assert_eq!(calls(), before);
    assert!(has(&o, b"d", b"a"));
    // The transaction and the handle are looked at before the condition.
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    tx.commit().unwrap();
    let bad = Cond::DKEY_INSERT;
    assert!(matches!(
        o.punch_dkey_with(Some(&tx), bad, b"d"),
        Err(Error::InvalidArgument(m)) if m.contains("transaction")
    ));
    assert!(matches!(
        o.punch_akeys_with(Some(&tx), bad, b"d", &[b"a"]),
        Err(Error::InvalidArgument(m)) if m.contains("transaction")
    ));
    tx.close().unwrap();
    let other = cont(&mem, "closing");
    let gone = other
        .object(oid(&other, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    other.close(T).unwrap();
    assert!(matches!(
        gone.punch_dkey_with(None, bad, b"d"),
        Err(Error::Closed)
    ));
    assert!(matches!(
        gone.punch_akeys_with(None, bad, b"d", &[b"a"]),
        Err(Error::Closed)
    ));
    assert_eq!(calls(), before);
}

/// Every combination of conditions of an update, for keys that are there and
/// keys that are not, in and outside a transaction.
#[test]
fn conditions_of_an_update() {
    let mem = backend();
    let c = cont(&mem, "objs");
    for (ty, class) in [
        (ObjectType::MultiHashed, ObjectClass::SX),
        (ObjectType::MultiHashed, ObjectClass::EC_2P1G1),
        (ObjectType::KvHashed, ObjectClass::S1),
        (ObjectType::ArrayByte, ObjectClass::S1),
    ] {
        for in_tx in [false, true] {
            let o = c
                .object(oid_of(&c, ty, class), OpenMode::ReadWrite)
                .unwrap();
            check_conditions(&c, &o, in_tx, ty == ObjectType::MultiHashed);
        }
    }
}

#[test]
fn conditional_punches_of_both_kinds_of_values() {
    let mem = backend();
    let c = cont(&mem, "objs");
    for ty in [
        ObjectType::KvHashed,
        ObjectType::KvUint64,
        ObjectType::ArrayByte,
        ObjectType::MultiHashed,
    ] {
        let o = c.object(oid(&c, ty), OpenMode::ReadWrite).unwrap();
        for in_tx in [false, true] {
            check_conditional_punches(&c, &o, in_tx);
        }
    }
}

#[test]
fn one_value_for_a_dkey() {
    let mem = backend();
    let c = cont(&mem, "objs");
    for ty in [
        ObjectType::KvHashed,
        ObjectType::KvUint64,
        ObjectType::KvLexical,
        ObjectType::ArrayByte,
    ] {
        check_one_value(&c.object(oid(&c, ty), OpenMode::ReadWrite).unwrap());
    }
}

#[test]
fn a_key_with_the_other_kind_of_value_exists() {
    let mem = backend();
    let c = cont(&mem, "objs");
    for ty in [
        ObjectType::MultiHashed,
        ObjectType::KvHashed,
        ObjectType::ArrayByte,
    ] {
        check_other_kind(&c, ty, oid(&c, ty));
        check_reads_of_the_other_kind(&c, ty, oid(&c, ty));
    }
    // With erasure code a shard that knows every akey is asked after the one for the
    // records. It does not look at the kind, and nothing is read.
    let id = oid_of(&c, ObjectType::MultiHashed, ObjectClass::EC_2P1G1);
    let o = c.object(id, OpenMode::ReadWrite).unwrap();
    o.put_single(None, b"d", b"a", b"old").unwrap();
    for cond in [Cond::DKEY_FETCH, Cond::AKEY_FETCH] {
        for (akey, there) in [(b"a", true), (b"b", false)] {
            let mut b = *b"---";
            let all = [Recx::new(0, 3)];
            let f = o.fetch(b"d").cond(cond).records(akey, 1, &all, &mut b);
            let r = f.execute().map(drop);
            match there {
                true => r.unwrap(),
                false => assert!(r.unwrap_err().is_not_found(), "{cond:?}"),
            }
            assert_eq!(&b, b"---", "{cond:?}");
        }
    }
}

/// libdaos can make a transaction of an update with a condition, and cannot count
/// this one there.
#[test]
fn an_insert_of_about_2_gib_is_refused() {
    let mem = backend();
    let c = cont(&mem, "objs");
    let big = vec![0; (1 << 31) - 24];
    let refused = |r: Result<(), Error>| assert!(matches!(r, Err(Error::InvalidArgument(_))));
    let kv = c
        .kv(oid(&c, ObjectType::KvHashed), OpenMode::ReadWrite)
        .unwrap();
    // This comes before the look, with a transaction and without one.
    let reads = || ["daos_kv_get", "daos_obj_fetch"].map(|op| mem.calls(op));
    let before = reads();
    refused(kv.put_if_absent(None, "k", &big).map(drop));
    assert_eq!(mem.calls("daos_kv_put"), 0);
    let o = c
        .object(oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    for cond in [Cond::DKEY_INSERT, Cond::AKEY_INSERT] {
        refused(o.update(b"d").cond(cond).single(b"a", &big).execute());
    }
    let all = [Recx::new(0, big.len() as u64)];
    let u = o.update(b"d").cond(Cond::DKEY_INSERT);
    refused(u.records(b"a", 1, &all, &big).execute());
    assert_eq!(mem.calls("daos_obj_update"), 0);
    assert_eq!(mem.calls("daos_tx_open"), 0);
    // Also when the key is there.
    kv.put(None, "k", b"v").unwrap();
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    for (tx, key) in [
        (None, "k"),
        (None, "other"),
        (Some(&tx), "k"),
        (Some(&tx), "other"),
    ] {
        refused(kv.put_if_absent(tx, key, &big).map(drop));
    }
    for cond in [Cond::DKEY_UPDATE, Cond::AKEY_INSERT, Cond::NONE] {
        refused(
            o.update(b"d")
                .cond(cond)
                .tx(&tx)
                .single(b"a", &big)
                .execute(),
        );
    }
    assert_eq!(reads(), before);
    kv.put(Some(&tx), "other", b"v").unwrap();
    tx.commit().unwrap();
    tx.close().unwrap();
    assert!(!kv.put_if_absent(None, "other", b"w").unwrap());
}

/// A change is refused also when the value of the other kind comes from the
/// same transaction, or from another writer before the commit. Nothing of the
/// transaction is stored then.
#[test]
fn a_commit_replaces_no_value_of_the_other_kind() {
    let mem = backend();
    let c = cont(&mem, "objs");
    let o = c
        .object(oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    let p = c
        .object(oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    for own in [true, false] {
        o.punch(None).unwrap();
        p.punch(None).unwrap();
        let mut tx = c.tx(TxMode::ReadWrite).unwrap();
        p.put_single(Some(&tx), b"d", b"a", b"v").unwrap();
        if own {
            o.put_single(Some(&tx), b"d", b"a", b"one").unwrap();
        }
        o.write_records(Some(&tx), b"d", b"a", 1, 0, b"two")
            .unwrap();
        if !own {
            o.put_single(None, b"d", b"a", b"one").unwrap();
            p.put_single(None, b"e", b"a", b"v").unwrap();
        }
        let e = tx.commit().unwrap_err();
        assert_eq!(e.der().unwrap().name(), "DER_NO_PERM");
        tx.close().unwrap();
        assert_eq!(p.get_single_vec(None, b"d", b"a").unwrap(), None);
        let left = o.get_single_vec(None, b"d", b"a").unwrap();
        assert_eq!(left.is_some(), !own);
    }
}

#[test]
fn updates_that_the_servers_refuse() {
    let mem = backend();
    let c = cont(&mem, "objs");
    let id = oid(&c, ObjectType::MultiHashed);
    check_refused_updates(&c, &c.object(id, OpenMode::ReadWrite).unwrap());
}

#[test]
fn a_punch_of_cells_leaves_other_dkeys() {
    let mem = backend();
    let c = cont(&mem, "objs");
    check_a_punch_of_cells(&c, oid(&c, ObjectType::Array));
    check_the_last_cells(&c, || oid(&c, ObjectType::Array));
}

/// An array is created once, without a transaction. A call that fails before the
/// sizes are stored leaves neither the array nor a handle.
#[test]
fn an_array_is_created_once() {
    let mem = backend();
    let c = cont(&mem, "objs");
    let (id, none) = (oid(&c, ObjectType::Array), oid(&c, ObjectType::Array));
    let a = c.array_create(id, 4, 16).unwrap();
    a.write_at(None, 0, b"kept").unwrap();
    let e = c.array_create(id, 1, 64).unwrap_err();
    assert!(e.is_already_exists(), "{e}");
    let a = c.array_open(id, OpenMode::ReadOnly).unwrap();
    assert_eq!((a.cell_size(), a.chunk_size()), (4, 16));
    for op in ["daos_obj_open", "daos_obj_fetch", "daos_array_create"] {
        mem.fail_next(op, -1007);
        let e = c.array_create(none, 1, 64).unwrap_err();
        assert_eq!(e.der().unwrap().value(), 1007, "{op}");
        let r = c.array_open(none, OpenMode::ReadOnly);
        assert!(matches!(&r, Err(e) if e.is_not_found()), "{op}: {r:?}");
    }
    // A container that is open for reading.
    let options = ContainerOptions::new("pool", "objs").access(Access::ReadOnly);
    let reader = Container::open_mock(mem.clone(), &options).unwrap();
    let e = reader.array_create(none, 1, 64).unwrap_err();
    assert_eq!(e.der().unwrap().name(), "DER_NO_PERM");
    let r = c.array_open(none, OpenMode::ReadOnly);
    assert!(matches!(&r, Err(e) if e.is_not_found()), "{r:?}");
    drop((r, reader));
    // Another call creates the array between the look and the request.
    let id = oid(&c, ObjectType::Array);
    let pause = mem.pause_next("daos_array_create");
    let late = thread::scope(|s| {
        let late = s.spawn(|| c.array_create(id, 1, 64).map(|a| a.cell_size()));
        if !pause.wait_entered(T) {
            pause.release();
            panic!("the first call never came to its request");
        }
        let first = c.array_create(id, 4, 16).map(|a| a.cell_size());
        pause.release();
        assert_eq!(first.unwrap(), 4);
        late.join().unwrap()
    });
    assert!(matches!(&late, Err(e) if e.is_already_exists()), "{late:?}");
    let a = c.array_open(id, OpenMode::ReadOnly).unwrap();
    assert_eq!((a.cell_size(), a.chunk_size()), (4, 16));
    // A value under the keys of the sizes keeps the call from making an array.
    for sizes in [&[1u8; 24][..], &[1; 25]] {
        let id = oid(&c, ObjectType::Array);
        let o = c.object(id, OpenMode::ReadWrite).unwrap();
        o.put_single(None, &u64_key(0), b"0", sizes).unwrap();
        let before = mem.calls("daos_array_create");
        let e = c.array_create(id, 1, 64).unwrap_err();
        assert!(e.is_already_exists(), "{e}");
        assert_eq!(mem.calls("daos_array_create"), before);
    }
    for _ in 0..50 {
        let id = oid(&c, ObjectType::Array);
        let start = std::sync::Barrier::new(4);
        let made: Vec<u64> = std::thread::scope(|s| {
            let threads: Vec<_> = (1..=4u64)
                .map(|cell| {
                    let (c, start) = (&c, &start);
                    s.spawn(move || {
                        start.wait();
                        match c.array_create(id, cell, 16) {
                            Ok(a) => Some(a.cell_size()),
                            Err(e) if e.is_already_exists() => None,
                            Err(e) => panic!("{e}"),
                        }
                    })
                })
                .collect();
            threads
                .into_iter()
                .filter_map(|t| t.join().unwrap())
                .collect()
        });
        let a = c.array_open(id, OpenMode::ReadOnly).unwrap();
        assert_eq!(made, [a.cell_size()]);
    }
    assert_eq!(mem.calls("daos_tx_open"), 0);
    drop(a);
    c.close(Duration::from_secs(30)).unwrap();
}

#[test]
fn akeys_of_one_value_are_not_listed_in_a_transaction() {
    let mem = backend();
    let c = cont(&mem, "objs");
    for (ty, refused) in [
        (ObjectType::KvHashed, true),
        (ObjectType::KvUint64, true),
        (ObjectType::KvLexical, true),
        (ObjectType::ArrayByte, true),
        (ObjectType::MultiHashed, false),
    ] {
        let o = c.object(oid(&c, ty), OpenMode::ReadWrite).unwrap();
        check_akey_listing_in_a_transaction(&c, &o, refused);
        let mut tx = c.tx(TxMode::ReadWrite).unwrap();
        let before = mem.calls("daos_obj_list_akey");
        drop(o.akeys_in(&tx, &u64_key(7)).map(|k| k.count()));
        assert_eq!(mem.calls("daos_obj_list_akey") == before, refused);
        tx.abort().unwrap();
        tx.close().unwrap();
    }
}

/// A dkey is found by an insert that names another akey first, also when the
/// records of that one belong on another data shard.
#[test]
fn a_dkey_is_found_whatever_the_update_names() {
    let mem = backend();
    let c = cont(&mem, "objs");
    let id = oid_of(&c, ObjectType::MultiHashed, ObjectClass::EC_2P1G1);
    let o = c.object(id, OpenMode::ReadWrite).unwrap();
    o.write_records(None, b"d", b"a", 1, 0, b"old").unwrap();
    let first = [Recx::new(0, 3)];
    let update = |cond| {
        let u = o.update(b"d").records(b"b", 1, &first, b"new");
        u.records(b"a", 1, &first, b"new").cond(cond).execute()
    };
    let e = update(Cond::DKEY_INSERT).unwrap_err();
    assert!(e.is_already_exists(), "{e}");
    let mut b = *b"---";
    o.read_records(None, b"d", b"a", 1, 0, &mut b).unwrap();
    assert_eq!(&b, b"old");
    update(Cond::DKEY_UPDATE).unwrap();
    o.punch_dkey_with(None, Cond::PUNCH, b"d").unwrap();
}

/// The answer of a call is that of its transaction, committed or not, also when
/// the transaction cannot be closed. The close of the container returns that.
#[test]
fn a_failed_close_does_not_hide_the_answer() {
    for there in [false, true] {
        let mem = backend();
        let c = cont(&mem, "objs");
        let o = c
            .object(oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
            .unwrap();
        // A call that makes a transaction for this object class.
        let kv = oid_of(&c, ObjectType::KvHashed, ObjectClass::EC_2P1G1);
        let kv = c.kv(kv, OpenMode::ReadWrite).unwrap();
        o.put_single(None, b"d", b"other", b"v").unwrap();
        if there {
            o.put_single(None, b"d", b"a", b"old").unwrap();
            kv.put(None, "k", b"old").unwrap();
        }
        let closes = mem.calls("daos_tx_close");
        mem.fail_next("daos_tx_close", -1012);
        let u = o.update(b"d").single(b"a", b"new").cond(Cond::AKEY_INSERT);
        match there {
            true => assert!(u.execute().unwrap_err().is_already_exists()),
            false => u.execute().unwrap(),
        }
        mem.fail_next("daos_tx_close", -1012);
        assert_eq!(kv.put_if_absent(None, "k", b"new").unwrap(), !there);
        assert_eq!(mem.calls("daos_tx_close"), closes + 2);
        let want = if there { &b"old"[..] } else { b"new" };
        let v = o.get_single_vec(None, b"d", b"a").unwrap();
        assert_eq!(v.as_deref(), Some(want));
        assert_eq!(kv.get(None, "k").unwrap().as_deref(), Some(want));
        drop((o, kv));
        let e = c.close(Duration::from_secs(30)).unwrap_err();
        assert_eq!(e.der().unwrap().value(), 1012);
    }
}

/// The conditions of an update and a punch of keys that exist, and of an insert into
/// a key-value object of an erasure-code class, are never those of DAOS, which its
/// servers take for met when they are not.
#[test]
fn conditional_changes_are_transactions() {
    const RESTART: i32 = -2025;
    let mem = backend();
    let c = cont(&mem, "objs");
    let o = c
        .object(oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    let kv = oid_of(&c, ObjectType::KvHashed, ObjectClass::EC_2P1G1);
    let kv = c.kv(kv, OpenMode::ReadWrite).unwrap();
    type Call<'a> = &'a dyn Fn(Option<&daos::Tx<'_>>) -> Result<(), Error>;
    let update = |tx: Option<&daos::Tx<'_>>| {
        let u = o.update(b"u").single(b"a", b"v").cond(Cond::AKEY_INSERT);
        match tx {
            Some(tx) => u.tx(tx).execute(),
            None => u.execute(),
        }
    };
    let calls: [(Call<'_>, &str); 4] = [
        (&update, "daos_obj_update"),
        (
            &|tx| o.punch_dkey_with(tx, Cond::PUNCH, b"d"),
            "daos_obj_punch_dkeys",
        ),
        (
            &|tx| o.punch_akeys_with(tx, Cond::PUNCH, b"e", &[b"a", b"b"]),
            "daos_obj_punch_akeys",
        ),
        (
            &|tx| kv.put_if_absent(tx, "k", b"v").map(|new| assert!(new)),
            "daos_kv_put",
        ),
    ];
    let reset = || {
        kv.remove(None, "k").unwrap();
        o.punch_dkeys(None, &[b"u"]).unwrap();
        o.put_single(None, b"u", b"other", b"v").unwrap();
        o.put_single(None, b"d", b"a", b"v").unwrap();
        o.put_single(None, b"e", b"a", b"v").unwrap();
        o.put_single(None, b"e", b"b", b"v").unwrap();
    };
    for (call, op) in calls {
        // One transaction, also when the commit asks for a restart.
        for restarts in [0, 2] {
            reset();
            let count = |op| mem.calls(op);
            let before = ["daos_tx_open", "daos_tx_commit", "daos_tx_close", op].map(count);
            for _ in 0..restarts {
                mem.fail_next("daos_tx_commit", RESTART);
            }
            call(None).unwrap();
            let after = ["daos_tx_open", "daos_tx_commit", "daos_tx_close", op].map(count);
            let n: Vec<u64> = after.iter().zip(before).map(|(a, b)| a - b).collect();
            assert_eq!(n, [1, restarts + 1, 1, restarts + 1], "{op}");
            assert_eq!(mem.open_transactions(), 0);
        }
        // An error of any step changes nothing and leaves no transaction. An
        // insert has looked for the dkey once before, and then looks for a single value
        // and for records. A punch looks for each akey.
        let insert = op == "daos_obj_update";
        let second = u32::from(insert || op == "daos_obj_punch_akeys");
        let look = match op {
            "daos_kv_put" => "daos_kv_get",
            _ => "daos_obj_fetch",
        };
        let last = if insert { 2 } else { second };
        for (step, skip) in [
            ("daos_tx_open", 0),
            (look, 0),
            (look, second),
            (look, last),
            (op, 0),
            ("daos_tx_commit", 0),
        ] {
            reset();
            mem.fail_nth(step, skip, -1011, 1);
            let opens = mem.calls("daos_tx_open");
            let r = call(None);
            let opened = step != look || !insert || skip > 0;
            assert_eq!(mem.calls("daos_tx_open") > opens, opened, "{op}, {step}");
            assert!(
                matches!(&r, Err(Error::Daos { op, code, .. }) if *op == step && code.value() == 1011),
                "{op}, {step}: {r:?}"
            );
            assert_eq!(mem.open_transactions(), 0);
            let there = (
                o.single_size(None, b"u", b"a").unwrap(),
                o.single_size(None, b"d", b"a").unwrap(),
                o.single_size(None, b"e", b"a").unwrap(),
                o.single_size(None, b"e", b"b").unwrap(),
                kv.size(None, "k").unwrap(),
            );
            let want = (None, Some(1), Some(1), Some(1), None);
            assert_eq!(there, want, "{op}, {step}");
        }
        // In a transaction of the caller there is no other one, and one that
        // cannot write is refused before a request.
        reset();
        let opens = mem.calls("daos_tx_open");
        let mut tx = c.tx(TxMode::ReadWrite).unwrap();
        call(Some(&tx)).unwrap();
        tx.commit().unwrap();
        tx.close().unwrap();
        assert_eq!(mem.calls("daos_tx_open"), opens + 1);
        reset();
        let tx = c.tx(TxMode::ReadOnly).unwrap();
        let looks = mem.calls(look);
        assert!(matches!(call(Some(&tx)), Err(Error::InvalidArgument(_))));
        assert_eq!(mem.calls(look), looks);
        tx.close().unwrap();
    }
}

/// An insert of a key that does not exist can make the object. It makes no
/// transaction, and joins that of the caller.
#[test]
fn new_keys_are_inserted_without_a_transaction() {
    let mem = backend();
    let c = cont(&mem, "objs");
    let o = c
        .object(oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    let kv = c
        .kv(oid(&c, ObjectType::KvHashed), OpenMode::ReadWrite)
        .unwrap();
    let one_value = c
        .object(oid(&c, ObjectType::KvHashed), OpenMode::ReadWrite)
        .unwrap();
    let both = Cond::DKEY_INSERT | Cond::AKEY_INSERT;
    for (o, cond) in [&o, &one_value]
        .into_iter()
        .flat_map(|o| [Cond::DKEY_INSERT, Cond::AKEY_INSERT, both].map(|cond| (o, cond)))
    {
        let what = format!("{:?} {cond:?}", o.id().object_type());
        let insert = |v: &[u8]| o.update(b"d").single(b"a", v).cond(cond).execute();
        // With one value for a dkey it is looked for as a single value, then as
        // records.
        let looks = if o.id() == one_value.id() { 2 } else { 1 };
        let steps = (0..looks).map(|skip| ("daos_obj_fetch", skip));
        for (step, skip) in steps.chain([("daos_obj_update", 0)]) {
            mem.fail_nth(step, skip, -1011, 1);
            injected(&insert(b"v").unwrap_err(), step, -1011);
            assert_eq!(o.single_size(None, b"d", b"a").unwrap(), None, "{what}");
        }
        let count =
            || ["daos_tx_open", "daos_obj_fetch", "daos_obj_update"].map(|op| mem.calls(op));
        let before = count();
        insert(b"first").unwrap();
        let after = [before[0], before[1] + u64::from(looks), before[2] + 1];
        assert_eq!(count(), after, "{what}");
        // A key that the look finds is not left to the condition of DAOS.
        let e = insert(b"again").unwrap_err();
        assert!(e.is_already_exists(), "{what}: {e}");
        assert_eq!(mem.calls("daos_obj_update"), after[2], "{what}");
        let v = o.get_single_vec(None, b"d", b"a").unwrap();
        assert_eq!(v.unwrap(), b"first", "{what}");
        o.punch(None).unwrap();
    }
    let opens = mem.calls("daos_tx_open");
    for step in ["daos_kv_get", "daos_kv_put"] {
        mem.fail_next(step, -1011);
        injected(&kv.put_if_absent(None, "k", b"v").unwrap_err(), step, -1011);
        assert_eq!(kv.size(None, "k").unwrap(), None);
    }
    assert!(kv.put_if_absent(None, "k", b"first").unwrap());
    let puts = mem.calls("daos_kv_put");
    assert!(!kv.put_if_absent(None, "k", b"again").unwrap());
    assert_eq!(mem.calls("daos_kv_put"), puts);
    assert_eq!(kv.get(None, "k").unwrap().unwrap(), b"first");
    assert_eq!(mem.calls("daos_tx_open"), opens);
    // In a transaction of the caller there is no other one, and one that cannot
    // write is refused before the look.
    let looks = || mem.calls("daos_kv_get") + mem.calls("daos_obj_fetch");
    let update = |tx: &daos::Tx<'_>| {
        let u = o.update(b"new").single(b"a", b"v").cond(Cond::DKEY_INSERT);
        u.tx(tx).execute()
    };
    let put = |tx: &daos::Tx<'_>| {
        kv.put_if_absent(Some(tx), "new", b"v")
            .map(|new| assert!(new))
    };
    let stored = || {
        let single = o.single_size(None, b"new", b"a").unwrap();
        (single, kv.size(None, "new").unwrap())
    };
    type Call<'a> = &'a dyn Fn(&daos::Tx<'_>) -> Result<(), Error>;
    for (call, then) in [
        (&update as Call<'_>, (Some(1), None)),
        (&put, (Some(1), Some(1))),
    ] {
        let tx = c.tx(TxMode::ReadOnly).unwrap();
        let before = looks();
        assert!(matches!(call(&tx), Err(Error::InvalidArgument(_))));
        assert_eq!(looks(), before);
        tx.close().unwrap();
        let mut tx = c.tx(TxMode::ReadWrite).unwrap();
        let opens = mem.calls("daos_tx_open");
        let was = stored();
        call(&tx).unwrap();
        assert_eq!(mem.calls("daos_tx_open"), opens);
        assert_eq!(stored(), was, "stored before the commit");
        tx.commit().unwrap();
        tx.close().unwrap();
        assert_eq!(stored(), then);
        assert_ne!(was, then);
    }
}

/// Not every shard of an erasure-code object knows every dkey, and an object of a
/// type without a name can have akeys or not. An insert there stays a transaction.
#[test]
fn new_keys_of_other_objects_are_inserted_in_a_transaction() {
    let mem = backend();
    let c = cont(&mem, "objs");
    let ec = |ty| oid_of(&c, ty, ObjectClass::EC_2P1G1);
    let o = c
        .object(ec(ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    let kv = c.kv(ec(ObjectType::KvHashed), OpenMode::ReadWrite).unwrap();
    // The type of an object ID table.
    let id = oid(&c, ObjectType::MultiHashed);
    let id = ObjectId::new(id.lo, (id.hi & (u64::MAX >> 8)) | (1 << 56));
    assert_eq!(id.object_type(), None);
    let table = c.object(id, OpenMode::ReadWrite).unwrap();
    for (o, cond) in [&o, &table]
        .into_iter()
        .flat_map(|o| [Cond::DKEY_INSERT, Cond::AKEY_INSERT].map(|cond| (o, cond)))
    {
        let commits = mem.calls("daos_tx_commit");
        let insert = |v: &[u8]| {
            let u = o.update(b"d").single(b"a", v).single(b"b", v);
            u.cond(cond).execute()
        };
        insert(b"first").unwrap();
        assert_eq!(mem.calls("daos_tx_commit"), commits + 1);
        o.punch_akeys(None, b"d", &[b"a"]).unwrap();
        let e = insert(b"again").unwrap_err();
        assert!(e.is_already_exists(), "{cond:?}: {e}");
        assert_eq!(o.single_size(None, b"d", b"a").unwrap(), None);
        let v = o.get_single_vec(None, b"d", b"b").unwrap();
        assert_eq!(v.unwrap(), b"first", "{cond:?}");
        o.punch(None).unwrap();
    }
    let commits = mem.calls("daos_tx_commit");
    assert!(kv.put_if_absent(None, "k", b"v").unwrap());
    assert!(!kv.put_if_absent(None, "k", b"v").unwrap());
    assert_eq!(mem.calls("daos_tx_commit"), commits + 2);
}

/// Another client makes the key after the look: the servers refuse the insert. An
/// insert of an akey then looks at the akeys of the new dkey.
#[test]
fn a_key_made_after_the_look_is_kept() {
    let mem = backend();
    let c = cont(&mem, "objs");
    let o = c
        .object(oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    let kv = c
        .kv(oid(&c, ObjectType::KvHashed), OpenMode::ReadWrite)
        .unwrap();
    // Run `call`, and `between` when it is about to send `op`.
    fn meet<R: Send>(
        mem: &MemDaos,
        op: &str,
        call: impl FnOnce() -> R + Send,
        between: impl FnOnce(),
    ) -> R {
        thread::scope(|s| {
            // Released when dropped, so also when `between` panics.
            let pause = mem.pause_next(op);
            let call = s.spawn(call);
            assert!(pause.wait_entered(T), "the call never came to {op}");
            between();
            pause.release();
            call.join().unwrap()
        })
    }
    let both = Cond::DKEY_INSERT | Cond::AKEY_INSERT;
    for (cond, theirs, stored) in [
        (Cond::DKEY_INSERT, b"a", false),
        (Cond::DKEY_INSERT, b"b", false),
        (both, b"b", false),
        (Cond::AKEY_INSERT, b"a", false),
        (Cond::AKEY_INSERT, b"b", true),
    ] {
        let what = format!("{cond:?} {theirs:?}");
        let insert = || o.update(b"d").single(b"a", b"mine").cond(cond).execute();
        let count = || ["daos_tx_open", "daos_obj_update"].map(|op| mem.calls(op));
        let before = count();
        let r = meet(&mem, "daos_obj_update", insert, || {
            o.put_single(None, b"d", theirs, b"theirs").unwrap();
        });
        // Only the insert of an akey goes on, in a transaction, which stores when
        // the akey is free.
        let on = u64::from(cond == Cond::AKEY_INSERT);
        let after = [before[0] + on, before[1] + 2 + u64::from(stored)];
        assert_eq!(count(), after, "{what}");
        match &r {
            Ok(()) => assert!(stored, "{what}"),
            Err(e) => assert!(!stored && e.is_already_exists(), "{what}: {e}"),
        }
        let v = o.get_single_vec(None, b"d", theirs).unwrap();
        assert_eq!(v.unwrap(), b"theirs", "{what}");
        let v = o.get_single_vec(None, b"d", b"a").unwrap();
        assert_eq!(v.is_some_and(|v| v == b"mine"), stored, "{what}");
        o.punch(None).unwrap();
    }
    // One value for a dkey, and the other kind of it.
    for cond in [Cond::DKEY_INSERT, Cond::AKEY_INSERT] {
        let o = c
            .object(oid(&c, ObjectType::KvHashed), OpenMode::ReadWrite)
            .unwrap();
        let insert = || o.update(b"d").single(b"0", b"mine").cond(cond).execute();
        let r = meet(&mem, "daos_obj_update", insert, || {
            o.write_records(None, b"d", b"0", 1, 0, b"theirs").unwrap();
        });
        assert!(
            matches!(&r, Err(e) if e.is_already_exists()),
            "{cond:?}: {r:?}"
        );
        let mut b = *b"------";
        o.read_records(None, b"d", b"0", 1, 0, &mut b).unwrap();
        assert_eq!(&b, b"theirs", "{cond:?}");
    }
    // The same kind: the value is there when the insert looks again.
    let o = c
        .object(oid(&c, ObjectType::KvHashed), OpenMode::ReadWrite)
        .unwrap();
    let insert = || {
        let u = o.update(b"d").single(b"0", b"mine");
        u.cond(Cond::AKEY_INSERT).execute()
    };
    let count = || ["daos_tx_open", "daos_obj_update"].map(|op| mem.calls(op));
    let before = count();
    let r = meet(&mem, "daos_obj_update", insert, || {
        o.put_single(None, b"d", b"0", b"theirs").unwrap();
    });
    assert!(matches!(&r, Err(e) if e.is_already_exists()), "{r:?}");
    assert_eq!(count(), [before[0] + 1, before[1] + 2]);
    let v = o.get_single_vec(None, b"d", b"0").unwrap();
    assert_eq!(v.unwrap(), b"theirs");
    let insert = || kv.put_if_absent(None, "k", b"mine").unwrap();
    let new = meet(&mem, "daos_kv_put", insert, || {
        kv.put(None, "k", b"theirs").unwrap();
    });
    assert!(!new);
    assert_eq!(kv.get(None, "k").unwrap().unwrap(), b"theirs");
}

/// A key that another client stores between the look and the commit is not
/// overwritten, and other keys of the object keep what was stored meanwhile.
#[test]
fn a_change_after_the_look_restarts() {
    let mem = backend();
    let c = cont(&mem, "objs");
    let o = c
        .object(oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    let kv = c
        .kv(oid(&c, ObjectType::KvHashed), OpenMode::ReadWrite)
        .unwrap();
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    assert!(kv.put_if_absent(Some(&tx), "k", b"mine").unwrap());
    kv.put(None, "k", b"theirs").unwrap();
    kv.put(None, "other", b"theirs").unwrap();
    assert!(tx.commit().unwrap_err().is_tx_restart());
    tx.restart().unwrap();
    assert!(!kv.put_if_absent(Some(&tx), "k", b"mine").unwrap());
    assert!(kv.put_if_absent(Some(&tx), "k2", b"mine").unwrap());
    kv.put(None, "other", b"again").unwrap();
    tx.commit().unwrap();
    tx.close().unwrap();
    let get = |k| kv.get(None, k).unwrap().unwrap();
    assert_eq!(
        [get("k"), get("k2")],
        [b"theirs".to_vec(), b"mine".to_vec()]
    );
    assert_eq!(get("other"), b"again");

    for (dkey, cond) in [
        (b"new".as_slice(), Cond::AKEY_INSERT),
        (b"d", Cond::AKEY_UPDATE),
        (b"d", Cond::DKEY_UPDATE),
    ] {
        o.put_single(None, b"d", b"a", b"v").unwrap();
        let mut tx = c.tx(TxMode::ReadWrite).unwrap();
        let u = o.update(dkey).single(b"a", b"mine").cond(cond);
        u.tx(&tx).execute().unwrap();
        match dkey {
            b"d" => o.punch_dkeys(None, &[b"d"]).unwrap(),
            _ => o.put_single(None, dkey, b"a", b"theirs").unwrap(),
        }
        assert!(tx.commit().unwrap_err().is_tx_restart());
        drop(tx);
    }
    assert_eq!(o.single_size(None, b"d", b"a").unwrap(), None);
    let mut b = [0u8; 6];
    o.get_single(None, b"new", b"a", &mut b).unwrap();
    assert_eq!(&b, b"theirs");
}

/// A commit makes the changes of the transaction, and no others.
#[test]
fn a_commit_keeps_what_others_stored() {
    let mem = backend();
    let c = cont(&mem, "objs");
    let o = c
        .object(oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    let get = |d: &[u8], a: &[u8]| o.get_single_vec(None, d, a).unwrap().unwrap_or_default();
    let read = |start, len| {
        let mut b = vec![b'-'; len];
        o.read_records(None, b"r", b"a", 1, start, &mut b).unwrap();
        b
    };
    for (d, a) in [(b"d", b"a"), (b"d", b"b"), (b"e", b"a"), (b"f", b"a")] {
        o.put_single(None, d, a, b"old").unwrap();
    }
    o.write_records(None, b"r", b"a", 1, 0, b"01234567")
        .unwrap();
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    let t = Some(&tx);
    o.put_single(t, b"d", b"a", b"mine").unwrap();
    o.punch_akeys(t, b"d", &[b"b"]).unwrap();
    o.punch_dkeys(t, &[b"f"]).unwrap();
    o.write_records(t, b"r", b"a", 1, 2, b"xy").unwrap();
    // Another client writes to the same dkeys, and to other ones.
    o.put_single(None, b"d", b"c", b"theirs").unwrap();
    o.put_single(None, b"e", b"a", b"theirs").unwrap();
    o.punch_akeys(None, b"d", &[b"a"]).unwrap();
    o.write_records(None, b"r", b"a", 1, 3, b"ZZ").unwrap();
    tx.commit().unwrap();
    tx.close().unwrap();
    assert_eq!(get(b"d", b"a"), b"mine");
    assert_eq!(get(b"d", b"b"), b"");
    assert_eq!(get(b"d", b"c"), b"theirs");
    assert_eq!(get(b"e", b"a"), b"theirs");
    assert_eq!(get(b"f", b"a"), b"");
    assert_eq!(read(0, 8), b"01xyZ567");

    let a = c.array_create(oid(&c, ObjectType::Array), 1, 16).unwrap();
    a.write_at(None, 0, b"0123456789").unwrap();
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    a.write_at(Some(&tx), 2, b"xy").unwrap();
    a.punch(Some(&tx), &[ArrayRange::new(8, 2)]).unwrap();
    a.write_at(None, 40, b"far").unwrap();
    tx.commit().unwrap();
    tx.close().unwrap();
    assert_eq!(a.size(None).unwrap(), 43);
    let mut b = [0u8; 10];
    a.read_at(None, 0, &mut b).unwrap();
    assert_eq!(&b, b"01xy4567\0\0");
    let mut b = [0u8; 3];
    a.read_at(None, 40, &mut b).unwrap();
    assert_eq!(&b, b"far");
}

/// Of several threads that insert a key one stores it, and none loses what
/// another one put under its own key.
#[test]
fn one_insert_of_a_key_succeeds() {
    const KEYS: usize = 50;
    let mem = backend();
    let c = cont(&mem, "objs");
    let kv = c
        .kv(oid(&c, ObjectType::KvHashed), OpenMode::ReadWrite)
        .unwrap();
    let won: usize = thread::scope(|s| {
        let threads: Vec<_> = (0..8u8)
            .map(|t| {
                let kv = &kv;
                s.spawn(move || {
                    let mut won = 0;
                    for i in 0..KEYS {
                        kv.put(None, &format!("own-{t}-{i}"), &[t]).unwrap();
                        won += usize::from(kv.put_if_absent(None, &format!("k{i}"), &[t]).unwrap());
                    }
                    won
                })
            })
            .collect();
        threads.into_iter().map(|t| t.join().unwrap()).sum()
    });
    assert_eq!(won, KEYS);
    assert_eq!(kv.keys().unwrap().count(), 9 * KEYS);
}

#[test]
fn punch_bit_on_update_and_fetch_is_refused_by_the_library() {
    const DER_INVAL: i32 = 1003;
    let mem = backend();
    let c = cont(&mem, "objs");
    let o = c
        .object(oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    o.put_single(None, b"d", b"a", b"v").unwrap();
    let r = o
        .update(b"d")
        .single(b"a", b"w")
        .cond(Cond::PUNCH)
        .execute();
    assert!(
        matches!(&r, Err(Error::Daos { code, .. }) if code.value() == DER_INVAL),
        "{r:?}"
    );
    let mut buf = [0u8; 4];
    let r = o
        .fetch(b"d")
        .single(b"a", &mut buf)
        .cond(Cond::PUNCH)
        .execute();
    assert!(
        matches!(&r, Err(Error::Daos { code, .. }) if code.value() == DER_INVAL),
        "{r:?}"
    );
    assert_eq!(
        o.get_single_vec(None, b"d", b"a").unwrap().as_deref(),
        Some(&b"v"[..])
    );
}

#[test]
fn several_dkeys_are_punched_one_call_each() {
    const DER_IO: i32 = -2001;
    let mem = backend();
    let c = cont(&mem, "objs");
    let o = c
        .object(oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    let keys: [&[u8]; 3] = [b"k1", b"k2", b"k3"];
    let fill = || {
        for k in keys {
            o.put_single(None, k, b"a", b"v").unwrap();
        }
    };
    fill();
    let n = mem.calls("daos_obj_punch_dkeys");
    o.punch_dkeys(None, &keys).unwrap();
    assert_eq!(mem.calls("daos_obj_punch_dkeys"), n + 3);
    assert!(keys.iter().all(|k| !has(&o, k, b"a")));
    // The second call fails: the first key is gone, the others stay.
    fill();
    mem.fail_nth("daos_obj_punch_dkeys", 1, DER_IO, 1);
    let r = o.punch_dkeys(None, &keys);
    assert!(
        matches!(&r, Err(Error::Daos { code, .. }) if code.value() == -DER_IO),
        "{r:?}"
    );
    assert!(!has(&o, b"k1", b"a") && has(&o, b"k2", b"a") && has(&o, b"k3", b"a"));
    // Every key is checked before the first call.
    let i = c
        .object(oid(&c, ObjectType::DkeyUint64), OpenMode::ReadWrite)
        .unwrap();
    i.put_single(None, &u64_key(1), b"a", b"v").unwrap();
    let n = mem.calls("daos_obj_punch_dkeys");
    let valid = u64_key(1);
    let r = i.punch_dkeys(None, &[&valid, b"12345"]);
    assert!(matches!(r, Err(Error::InvalidArgument(_))), "{r:?}");
    assert_eq!(mem.calls("daos_obj_punch_dkeys"), n);
    assert!(has(&i, &valid, b"a"));
}

#[test]
fn failed_punch_of_several_dkeys_in_a_transaction() {
    const DER_IO: i32 = -2001;
    let mem = backend();
    let c = cont(&mem, "objs");
    let o = c
        .object(oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    let keys: [&[u8]; 3] = [b"k1", b"k2", b"k3"];
    let fill = || {
        for k in keys {
            o.put_single(None, k, b"a", b"v").unwrap();
        }
    };
    let left = || keys.map(|k| has(&o, k, b"a"));
    // The transaction is dropped after the error: nothing was punched.
    fill();
    let tx = c.tx(TxMode::ReadWrite).unwrap();
    mem.fail_nth("daos_obj_punch_dkeys", 1, DER_IO, 1);
    let r = o.punch_dkeys(Some(&tx), &keys);
    assert!(
        matches!(&r, Err(Error::Daos { code, .. }) if code.value() == -DER_IO),
        "{r:?}"
    );
    assert!(!tx.needs_restart() && !tx.is_committed());
    drop(tx);
    assert_eq!(left(), [true, true, true]);
    // The transaction is committed after the error: the punch made before
    // the failure is applied.
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    mem.fail_nth("daos_obj_punch_dkeys", 1, DER_IO, 1);
    assert!(o.punch_dkeys(Some(&tx), &keys).is_err());
    tx.commit().unwrap();
    tx.close().unwrap();
    assert_eq!(left(), [false, true, true]);
    // Without a failure: all with the commit, none before it.
    fill();
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    o.punch_dkeys(Some(&tx), &keys).unwrap();
    assert_eq!(left(), [true, true, true]);
    tx.commit().unwrap();
    tx.close().unwrap();
    assert_eq!(left(), [false, false, false]);
}

#[test]
fn enumeration_batches_growth_and_limits() {
    let mem = backend();
    let c = cont(&mem, "objs");
    let o = c
        .object(oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    for i in 0..1000 {
        o.put_single(None, format!("key-{i:04}").as_bytes(), b"a", b"v")
            .unwrap();
    }
    let lists = mem.calls("daos_obj_list_dkey");
    let mut keys: Vec<Vec<u8>> = o
        .dkeys()
        .unwrap()
        .batch_size(7, 64)
        .map(Result::unwrap)
        .collect();
    keys.sort();
    assert_eq!(keys.len(), 1000);
    assert_eq!(keys[999], b"key-0999");
    assert!(mem.calls("daos_obj_list_dkey") - lists >= 143);
    // next_batch without per-key allocation.
    let mut it = o.dkeys().unwrap().batch_size(100, 4096);
    let mut n = 0;
    while let Some(batch) = it.next_batch().unwrap() {
        n += batch.count();
    }
    assert_eq!(n, 1000);
    // A key longer than the buffer: the buffer grows.
    let long = vec![b'x'; 5000];
    o.put_single(None, &long, b"a", b"v").unwrap();
    let found = o
        .dkeys()
        .unwrap()
        .batch_size(4, 16)
        .filter(|k| k.as_ref().unwrap().len() == 5000)
        .count();
    assert_eq!(found, 1);
    // Exact fit KEY2BIG once: grow and finish.
    mem.inject_key2big(1, None);
    assert_eq!(o.akeys(b"key-0001").unwrap().count(), 1);
    // KEY2BIG forever: stop after a fixed number of calls.
    mem.inject_key2big(1000, Some(1));
    let before = mem.calls("daos_obj_list_dkey");
    let r: Vec<_> = o.dkeys().unwrap().collect();
    assert_eq!(r.len(), 1);
    assert!(r[0].is_err());
    assert_eq!(mem.calls("daos_obj_list_dkey") - before, 9);
    mem.inject_key2big(0, None);
    // Limit of the key buffer.
    let r: Vec<_> = o
        .dkeys()
        .unwrap()
        .batch_size(4, 16)
        .max_key_buffer(1024)
        .collect();
    assert!(r
        .iter()
        .any(|k| matches!(k, Err(Error::BufferTooSmall { .. }))));
    // Erasure-code classes are listed as well.
    let ec = c
        .generate_oid(
            1,
            0,
            ObjectType::MultiHashed,
            ObjectClass::EC_2P1G1,
            ClassHints::default(),
        )
        .unwrap();
    assert!(ec.is_erasure_coded());
    let eo = c.object(ec, OpenMode::ReadWrite).unwrap();
    assert_eq!(eo.dkeys().unwrap().count(), 0);
    eo.put_single(None, b"d", b"a", b"v").unwrap();
    assert_eq!(eo.dkeys().unwrap().next().unwrap().unwrap(), b"d");
    assert_eq!(eo.akeys(b"d").unwrap().next().unwrap().unwrap(), b"a");
    let ekv = c
        .generate_oid(
            2,
            0,
            ObjectType::KvHashed,
            ObjectClass::EC_4P1GX,
            ClassHints::default(),
        )
        .unwrap();
    let ekv = c.kv(ekv, OpenMode::ReadWrite).unwrap();
    ekv.put(None, "k", b"v").unwrap();
    assert_eq!(ekv.keys().unwrap().next().unwrap().unwrap(), "k");
}

/// Dkeys, akeys and KV keys of erasure-code objects at several batch sizes;
/// the key types that the library would not merge are refused before a call.
#[test]
fn ec_keys_are_listed_complete() {
    let mem = backend();
    let c = cont(&mem, "objs");
    let new = |ty| {
        c.oid_allocator()
            .next(ty, ObjectClass::EC_2P1G1, ClassHints::default())
            .unwrap()
    };
    let object = |ty| c.object(new(ty), OpenMode::ReadWrite).unwrap();
    let want: Vec<Vec<u8>> = (0..500)
        .map(|i| format!("key-{i:05}").into_bytes())
        .collect();
    let o = object(ObjectType::MultiHashed);
    let kv = c
        .kv(new(ObjectType::KvHashed), OpenMode::ReadWrite)
        .unwrap();
    for k in &want {
        o.put_single(None, k, b"a", b"v").unwrap();
        o.put_single(None, &want[0], k, b"v").unwrap();
        kv.put(None, std::str::from_utf8(k).unwrap(), b"v").unwrap();
    }
    let mut akeys = vec![b"a".to_vec()];
    akeys.extend(want.iter().cloned());
    let tx = c.tx(TxMode::ReadOnly).unwrap();
    for size in [Some((8, 256)), Some((97, 2048)), None] {
        let (keys, bytes) = size.unwrap_or((
            daos::obj::DEFAULT_BATCH_KEYS,
            daos::obj::DEFAULT_BATCH_BYTES,
        ));
        for got in [
            o.dkeys().unwrap().batch_size(keys, bytes).collect(),
            o.dkeys_in(&tx).unwrap().batch_size(keys, bytes).collect(),
            kv.keys()
                .unwrap()
                .batch_size(keys, bytes)
                .map(|k| k.map(String::into_bytes))
                .collect(),
            kv.keys_in(&tx)
                .unwrap()
                .batch_size(keys, bytes)
                .map(|k| k.map(String::into_bytes))
                .collect::<Result<Vec<_>, _>>(),
        ] {
            assert_eq!(got.unwrap(), want, "{size:?}");
        }
        let it = o.akeys(&want[0]).unwrap().batch_size(keys, bytes);
        assert_eq!(it.collect::<Result<Vec<_>, _>>().unwrap(), akeys);
        let it = o.akeys_in(&tx, &want[0]).unwrap().batch_size(keys, bytes);
        assert_eq!(it.collect::<Result<Vec<_>, _>>().unwrap(), akeys);
    }
    tx.close().unwrap();
    // Dropped early and run out, through the public API.
    let mut it = o.dkeys().unwrap().batch_size(8, 256);
    it.next().unwrap().unwrap();
    drop(it);
    let mut it = kv.keys().unwrap().batch_size(8, 256);
    it.next().unwrap().unwrap();
    it.finish().unwrap();
    assert_eq!(mem.stats().enumerations_leaked, 0);

    let calls =
        || ["daos_obj_list_dkey", "daos_obj_list_akey", "daos_kv_list"].map(|op| mem.calls(op));
    let before = calls();
    let refused = |r: Result<daos::obj::KeyIter, Error>| {
        assert!(matches!(r, Err(Error::Unsupported { .. })), "{r:?}")
    };
    refused(object(ObjectType::DkeyLexical).dkeys());
    refused(object(ObjectType::MultiLexical).dkeys());
    refused(object(ObjectType::DkeyUint64).akeys(&u64_key(1)));
    refused(object(ObjectType::AkeyUint64).akeys(b"d"));
    let lexical = c
        .kv(new(ObjectType::KvLexical), OpenMode::ReadWrite)
        .unwrap();
    assert!(matches!(lexical.keys(), Err(Error::Unsupported { .. })));
    assert_eq!(calls(), before);
}

/// A buffer of a few bytes grows. Objects of five shards are asked for no
/// more keys than it has bytes: libdaos would divide it for many keys, and a
/// shard would get none.
#[test]
fn ec_keys_are_listed_from_a_tiny_buffer() {
    let mem = backend();
    let c = cont(&mem, "objs");
    let new = |ty| {
        c.oid_allocator()
            .next(ty, ObjectClass::EC_4P1G1, ClassHints::default())
            .unwrap()
    };
    let o = c
        .object(new(ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    let kv = c
        .kv(new(ObjectType::KvHashed), OpenMode::ReadWrite)
        .unwrap();
    for i in 0..100 {
        let k = format!("key-{i:05}");
        o.put_single(None, k.as_bytes(), b"a", b"v").unwrap();
        kv.put(None, &k, b"v").unwrap();
    }
    for bytes in 0..20 {
        let it = o.dkeys().unwrap().batch_size(128, bytes);
        assert_eq!(it.map(Result::unwrap).count(), 100, "{bytes}");
        let it = kv.keys().unwrap().batch_size(128, bytes);
        assert_eq!(it.map(Result::unwrap).count(), 100, "{bytes}");
    }
}

#[test]
fn allocated_object_ids_leave_out_zero() {
    for batch in [1, 2, 1024] {
        let mem = backend();
        let c = cont(&mem, "objs");
        let a = c.oid_allocator().batch_size(batch);
        for _ in 0..3 {
            let id = a
                .next(
                    ObjectType::MultiHashed,
                    ObjectClass::UNKNOWN,
                    ClassHints::default(),
                )
                .unwrap();
            assert_ne!(id.lo, 0, "batch {batch}");
        }
    }
}

#[test]
fn oid_generation_and_allocation() {
    let mem = backend();
    let c = cont(&mem, "objs");
    // The container counts from 0. The range with 0, which DFS uses in a
    // POSIX container, is not handed out.
    let first = c.alloc_oids(10).unwrap();
    assert_eq!((first, mem.calls("daos_cont_alloc_oids")), (10, 2));
    let second = c.alloc_oids(1).unwrap();
    assert_eq!((second, mem.calls("daos_cont_alloc_oids")), (20, 3));
    let a = c.oid_allocator().batch_size(2);
    let ids: Vec<ObjectId> = (0..5)
        .map(|_| {
            a.next(ObjectType::Array, ObjectClass::S1, ClassHints::default())
                .unwrap()
        })
        .collect();
    let mut lo: Vec<u64> = ids.iter().map(|i| i.lo).collect();
    lo.dedup();
    assert_eq!(lo.len(), 5);
    assert!(ids
        .iter()
        .all(|i| i.object_type() == Some(ObjectType::Array)));
    assert!(ids.iter().all(|i| i.class() == ObjectClass::S1));
    let g = c
        .generate_oid(
            5,
            0xABCD,
            ObjectType::KvHashed,
            ObjectClass::UNKNOWN,
            ClassHints::default(),
        )
        .unwrap();
    assert_eq!(g.lo, 5);
    assert_eq!(g.hi & 0xFFFF_FFFF, 0xABCD);
    assert_eq!(g.object_type(), Some(ObjectType::KvHashed));
}

// -- KV --------------------------------------------------------------------------

#[test]
fn kv_api() {
    let mem = backend();
    let c = cont(&mem, "kv");
    let kv = c
        .kv(oid(&c, ObjectType::KvHashed), OpenMode::ReadWrite)
        .unwrap();
    assert_eq!(kv.get(None, "a").unwrap(), None);
    kv.put(None, "a", b"1").unwrap();
    kv.put(None, "b", b"22").unwrap();
    assert_eq!(kv.get(None, "b").unwrap().as_deref(), Some(&b"22"[..]));
    assert_eq!(kv.size(None, "b").unwrap(), Some(2));
    assert!(!kv.put_if_absent(None, "a", b"x").unwrap());
    assert!(kv.put_if_absent(None, "c", b"3").unwrap());
    let mut buf = [0u8; 1];
    match kv.get_into(None, "b", &mut buf) {
        Err(Error::BufferTooSmall { needed, .. }) => assert_eq!(needed, 2),
        other => panic!("{other:?}"),
    }
    match kv.get_into(None, "b", &mut []) {
        Err(Error::BufferTooSmall { needed, .. }) => assert_eq!(needed, 2),
        other => panic!("{other:?}"),
    }
    assert_eq!(kv.get_into(None, "zz", &mut []).unwrap(), None);
    let mut keys: Vec<String> = kv.keys().unwrap().map(Result::unwrap).collect();
    keys.sort();
    assert_eq!(keys, ["a", "b", "c"]);
    kv.remove(None, "a").unwrap();
    assert_eq!(kv.get(None, "a").unwrap(), None);
    assert!(matches!(
        kv.put(None, "", b"x"),
        Err(Error::InvalidArgument(_))
    ));
    assert!(matches!(
        kv.put(None, "a\0b", b"x"),
        Err(Error::InvalidArgument(_))
    ));
    assert!(matches!(
        kv.put(None, "e", b""),
        Err(Error::InvalidArgument(_))
    ));
    // KvUint64 goes through the object API with KV_AKEY.
    let u = oid(&c, ObjectType::KvUint64);
    assert!(matches!(
        c.kv(u, OpenMode::ReadWrite),
        Err(Error::InvalidArgument(_))
    ));
    let o = c.object(u, OpenMode::ReadWrite).unwrap();
    o.put_single(None, &u64_key(42), KV_AKEY, b"answer")
        .unwrap();
    assert_eq!(
        o.get_single_vec(None, &u64_key(42), KV_AKEY)
            .unwrap()
            .as_deref(),
        Some(&b"answer"[..])
    );
    // Destroy.
    kv.clone().destroy(None).unwrap();
    assert_eq!(kv.get(None, "b").unwrap(), None, "destroyed");
    // A multi-level object is not a KV.
    assert!(matches!(
        c.kv(oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite),
        Err(Error::InvalidArgument(_))
    ));
}

// -- arrays ----------------------------------------------------------------------

#[test]
fn arrays_per_type() {
    let mem = backend();
    let c = cont(&mem, "arr");
    // Ordinary array: counters are not interpreted, holes keep content.
    let id = oid(&c, ObjectType::Array);
    let a = c.array_create(id, 4, 16).unwrap();
    assert_eq!((a.cell_size(), a.chunk_size()), (4, 16));
    a.write_at(None, 0, &[1u8; 8]).unwrap();
    a.write_at(None, 10, &[2u8; 4]).unwrap();
    assert_eq!(a.size(None).unwrap(), 11);
    let mut buf = vec![0xEEu8; 44];
    let r = a.read_at(None, 0, &mut buf).unwrap();
    assert_eq!(r.counts(), None, "the backend wrote garbage counters");
    assert_eq!(&buf[..8], &[1u8; 8]);
    assert!(buf[8..40].iter().all(|b| *b == 0xEE), "hole untouched");
    assert_eq!(&buf[40..44], &[2u8; 4]);
    assert!(matches!(
        a.read_at_to_end(None, 0, &mut buf),
        Err(Error::InvalidArgument(_))
    ));
    let reopened = c.array_open(id, OpenMode::ReadOnly).unwrap();
    assert_eq!(reopened.cell_size(), 4);
    assert!(matches!(
        c.array_open(oid(&c, ObjectType::ArrayByte), OpenMode::ReadOnly),
        Err(Error::InvalidArgument(_))
    ));
    // Zero-cell requests make no call.
    let calls = mem.calls("daos_array_read")
        + mem.calls("daos_array_write")
        + mem.calls("daos_array_punch");
    a.write_at(None, 3, &[]).unwrap();
    assert_eq!(a.read_at(None, 3, &mut []).unwrap().counts(), None);
    a.write_ranges(None, &[], &[]).unwrap();
    a.read_ranges(None, &[ArrayRange::new(9, 0)], &mut [])
        .unwrap();
    a.punch(None, &[]).unwrap();
    assert_eq!(
        mem.calls("daos_array_read")
            + mem.calls("daos_array_write")
            + mem.calls("daos_array_punch"),
        calls
    );
    // Mixed zero and non-zero ranges.
    a.write_ranges(
        None,
        &[ArrayRange::new(5, 0), ArrayRange::new(2, 1)],
        &[9u8; 4],
    )
    .unwrap();
    assert!(matches!(
        a.write_at(None, 0, &[1u8; 3]),
        Err(Error::InvalidArgument(_))
    ));
    a.punch(None, &[ArrayRange::new(0, 2)]).unwrap();
    a.set_size(None, 3).unwrap();
    assert_eq!(a.stat(None).unwrap().size, 3);
    // Byte array: counters exact, holes zero-filled.
    let b = c
        .array_open_with_attr(
            oid(&c, ObjectType::ArrayByte),
            OpenMode::ReadWrite,
            1,
            1 << 20,
        )
        .unwrap();
    b.write_at(None, 0, b"ab").unwrap();
    b.write_at(None, 6, b"z").unwrap();
    let mut buf = [0xEEu8; 10];
    let r = b.read_at(None, 0, &mut buf).unwrap();
    let counts = r.counts().unwrap();
    assert_eq!(counts.cells_read, 7);
    assert_eq!(counts.short_read_cells, 3);
    assert_eq!(&buf[..7], b"ab\0\0\0\0z");
    assert_eq!(b.read_at_to_end(None, 0, &mut buf).unwrap(), 7);
    // A read-only handle cannot destroy; the read-write one can.
    assert!(reopened
        .clone()
        .destroy(None)
        .unwrap_err()
        .is_permission_denied());
    reopened.close().unwrap();
    a.destroy(None).unwrap();
}

// -- transactions -----------------------------------------------------------------

#[test]
fn restart_after_a_partial_failure() {
    let mem = backend();
    let c = cont(&mem, "restart");
    let a = c
        .array_open_with_attr(oid(&c, ObjectType::ArrayByte), OpenMode::ReadWrite, 1, 64)
        .unwrap();
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    // Each failure comes after a write at a place that is not written
    // again; the restart drops it.
    a.write_at(Some(&tx), 0, b"abcd").unwrap();
    mem.fail_after_partial("daos_array_read", 0, -2025);
    let mut buf = [0u8; 4];
    let e = a.read_at(Some(&tx), 0, &mut buf).unwrap_err();
    assert!(e.is_tx_restart(), "{e}");
    tx.restart().unwrap();
    a.write_at(Some(&tx), 4, b"efgh").unwrap();
    mem.fail_after_partial("daos_array_write", 0, -2025);
    let e = a.write_at(Some(&tx), 12, b"zz").unwrap_err();
    assert!(e.is_tx_restart(), "{e}");
    tx.restart().unwrap();
    a.write_at(Some(&tx), 8, b"ij").unwrap();
    tx.commit().unwrap();
    tx.close().unwrap();
    let mut all = [0xEEu8; 10];
    assert_eq!(a.read_at_to_end(None, 0, &mut all).unwrap(), 10);
    assert_eq!(&all, b"\0\0\0\0\0\0\0\0ij");
}

#[test]
fn array_sizes_one_past_a_chunk_start_are_refused() {
    let mem = backend();
    let c = cont(&mem, "onepast");
    let a = c.array_create(oid(&c, ObjectType::Array), 1, 4).unwrap();
    a.write_at(None, 0, b"ABCDEFGHIJ").unwrap();
    let calls = mem.calls("daos_array_set_size");
    let unsupported = |r: daos::Result<()>| matches!(r, Err(Error::Unsupported { .. }));
    for cells in [1, 5, 9] {
        assert!(unsupported(a.set_size(None, cells)), "{cells}");
    }
    let tx = c.tx(TxMode::ReadWrite).unwrap();
    assert!(unsupported(a.set_size(Some(&tx), 5)));
    drop(tx);
    // The transaction is checked first.
    let ro = c.tx(TxMode::ReadOnly).unwrap();
    assert!(matches!(
        a.set_size(Some(&ro), 5),
        Err(Error::InvalidArgument(_))
    ));
    drop(ro);
    assert_eq!(mem.calls("daos_array_set_size"), calls);
    assert_eq!(a.size(None).unwrap(), 10);
    let mut buf = [0u8; 10];
    a.read_at(None, 0, &mut buf).unwrap();
    assert_eq!(&buf, b"ABCDEFGHIJ");
    // Every other size is passed on.
    for cells in [8, 6, 4, 0] {
        a.set_size(None, cells).unwrap();
        assert_eq!(a.size(None).unwrap(), cells);
    }
    assert_eq!(mem.calls("daos_array_set_size"), calls + 4);
}

#[test]
fn cells_of_another_size_are_refused() {
    let mem = backend();
    let c = cont(&mem, "cells");
    let id = oid(&c, ObjectType::ArrayAttr);
    let a = c
        .array_open_with_attr(id, OpenMode::ReadWrite, 1, 64)
        .unwrap();
    a.write_at(None, 0, b"abcd").unwrap();
    // The same array opened with a larger cell: refused before a byte is
    // moved, also in a transaction.
    let wide = c
        .array_open_with_attr(id, OpenMode::ReadWrite, 4, 64)
        .unwrap();
    let r = wide.write_at(None, 0, b"wxyz");
    assert!(
        matches!(
            &r,
            Err(Error::Daos {
                op: "daos_array_write",
                ..
            })
        ),
        "{r:?}"
    );
    let tx = c.tx(TxMode::ReadWrite).unwrap();
    assert!(wide.write_at(Some(&tx), 0, b"wxyz").is_err());
    drop(tx);
    let mut buf = [0xEEu8; 4];
    let r = wide.read_at(None, 0, &mut buf);
    assert!(
        matches!(
            &r,
            Err(Error::Daos {
                op: "daos_array_read",
                ..
            })
        ),
        "{r:?}"
    );
    assert_eq!(buf, [0xEE; 4]);
    // And with a smaller one.
    wide.write_at(None, 8, b"wxyz").unwrap();
    let mut one = [0xEEu8; 1];
    assert!(a.read_at(None, 8, &mut one).is_err());
    assert_eq!(one, [0xEE]);
    a.read_at(None, 0, &mut buf).unwrap();
    assert_eq!(&buf, b"abcd");
}

#[test]
fn transactions_commit_abort_restart() {
    let mem = backend();
    let c = cont(&mem, "tx");
    let kv = c
        .kv(oid(&c, ObjectType::KvHashed), OpenMode::ReadWrite)
        .unwrap();
    // Commit makes it visible; abort does not.
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    kv.put(Some(&tx), "k", b"1").unwrap();
    assert_eq!(
        kv.get(None, "k").unwrap(),
        None,
        "not visible before commit"
    );
    tx.commit().unwrap();
    tx.close().unwrap();
    assert_eq!(kv.get(None, "k").unwrap().as_deref(), Some(&b"1"[..]));
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    kv.put(Some(&tx), "k", b"2").unwrap();
    tx.abort().unwrap();
    assert!(matches!(
        kv.put(Some(&tx), "k", b"3"),
        Err(Error::InvalidArgument(_))
    ));
    drop(tx);
    assert_eq!(kv.get(None, "k").unwrap().as_deref(), Some(&b"1"[..]));
    // Closure API with restarts.
    let count = || ["daos_tx_open", "daos_tx_restart", "daos_tx_close"].map(|op| mem.calls(op));
    let before = count();
    mem.fail_nth("daos_tx_commit", 0, -2025, 2);
    let mut runs = 0;
    c.transaction(TxMode::ReadWrite, |tx| {
        runs += 1;
        kv.put(Some(tx), "k", b"9")
    })
    .unwrap();
    assert_eq!(runs, 3);
    // One native transaction: the servers know it again by its id.
    assert_eq!(count(), [before[0] + 1, before[1] + 2, before[2] + 1]);
    assert_eq!(kv.get(None, "k").unwrap().as_deref(), Some(&b"9"[..]));
    // Bounded restarts return the restart error.
    mem.fail_nth("daos_tx_commit", 0, -2025, 5);
    let e = c
        .transaction_with(TxMode::ReadWrite, &TxOptions::new().max_restarts(1), |tx| {
            kv.put(Some(tx), "k", b"0")
        })
        .unwrap_err();
    assert!(e.is_tx_restart(), "{e}");
    mem.clear_faults();
    // Other errors abort and are returned.
    let e = c
        .transaction(TxMode::ReadWrite, |_| -> daos::Result<()> {
            Err(Error::InvalidArgument("stop"))
        })
        .unwrap_err();
    assert!(matches!(e, Error::InvalidArgument("stop")));
    assert_eq!(mem.open_transactions(), 0);
    // Read-only tx refuses writes before the call.
    let ro = c.tx(TxMode::ReadOnly).unwrap();
    assert!(matches!(
        kv.put(Some(&ro), "k", b"x"),
        Err(Error::InvalidArgument(_))
    ));
    drop(ro);
    // A tx of another container connection is refused.
    let other = cont(&mem, "tx-other");
    let tx2 = other.tx(TxMode::ReadWrite).unwrap();
    assert!(matches!(
        kv.put(Some(&tx2), "k", b"x"),
        Err(Error::InvalidArgument(_))
    ));
    drop(tx2);
    // Iteration inside a transaction.
    let tx = c.tx(TxMode::ReadOnly).unwrap();
    assert_eq!(kv.keys_in(&tx).unwrap().count(), 1);
    drop(tx);
}

#[test]
fn reads_in_a_transaction_see_committed_data() {
    let mem = backend();
    let c = cont(&mem, "txread");
    let o = c
        .object(oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    let kv = c
        .kv(oid(&c, ObjectType::KvHashed), OpenMode::ReadWrite)
        .unwrap();
    let a = c
        .array_open_with_attr(
            oid(&c, ObjectType::ArrayByte),
            OpenMode::ReadWrite,
            1,
            1 << 20,
        )
        .unwrap();
    o.put_single(None, b"d", b"a", b"old").unwrap();
    kv.put(None, "k", b"old").unwrap();
    for commit in [false, true] {
        let mut tx = c.tx(TxMode::ReadWrite).unwrap();
        o.put_single(Some(&tx), b"d", b"a", b"new").unwrap();
        o.put_single(Some(&tx), b"e", b"a", b"new").unwrap();
        kv.put(Some(&tx), "k", b"new").unwrap();
        kv.put(Some(&tx), "l", b"new").unwrap();
        a.write_at(Some(&tx), 7, b"x").unwrap();
        // Every read through the transaction sees what was committed.
        let get = |d: &[u8]| o.get_single_vec(Some(&tx), d, b"a").unwrap();
        assert_eq!(get(b"d").as_deref(), Some(&b"old"[..]));
        assert_eq!(get(b"e"), None);
        let dkeys: Vec<Vec<u8>> = o
            .dkeys_in(&tx)
            .unwrap()
            .collect::<daos::Result<_>>()
            .unwrap();
        assert_eq!(dkeys, [b"d".to_vec()]);
        assert_eq!(
            kv.get(Some(&tx), "k").unwrap().as_deref(),
            Some(&b"old"[..])
        );
        assert_eq!(kv.get(Some(&tx), "l").unwrap(), None);
        let keys: Vec<String> = kv
            .keys_in(&tx)
            .unwrap()
            .collect::<daos::Result<_>>()
            .unwrap();
        assert_eq!(keys, ["k"]);
        assert_eq!(a.size(Some(&tx)).unwrap(), 0);
        let mut buf = [0xEEu8; 8];
        assert_eq!(a.read_at_to_end(Some(&tx), 0, &mut buf).unwrap(), 0);
        assert_eq!(buf, [0xEE; 8], "nothing below the old end");
        assert_eq!(a.size(None).unwrap(), 0);
        if commit {
            tx.commit().unwrap();
        } else {
            tx.abort().unwrap();
        }
        tx.close().unwrap();
    }
    // After the abort nothing changed; after the commit everything did.
    assert_eq!(
        o.get_single_vec(None, b"e", b"a").unwrap().as_deref(),
        Some(&b"new"[..])
    );
    assert_eq!(kv.get(None, "l").unwrap().as_deref(), Some(&b"new"[..]));
    assert_eq!(a.size(None).unwrap(), 8);
    let mut buf = [0xEEu8; 8];
    assert_eq!(a.read_at_to_end(None, 0, &mut buf).unwrap(), 8);
    assert_eq!(&buf, b"\0\0\0\0\0\0\0x");
}

#[test]
fn array_size_follows_the_transaction() {
    let mem = backend();
    let c = cont(&mem, "txsize");
    let a = c
        .array_open_with_attr(
            oid(&c, ObjectType::ArrayByte),
            OpenMode::ReadWrite,
            1,
            1 << 20,
        )
        .unwrap();
    a.write_at(None, 0, b"abcdefgh").unwrap();
    // A smaller size and a punch in an aborted transaction change nothing.
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    a.set_size(Some(&tx), 3).unwrap();
    a.punch(Some(&tx), &[ArrayRange::new(0, 1)]).unwrap();
    assert_eq!(a.size(Some(&tx)).unwrap(), 8);
    assert_eq!(a.size(None).unwrap(), 8);
    tx.abort().unwrap();
    tx.close().unwrap();
    let mut buf = [0u8; 8];
    a.read_at(None, 0, &mut buf).unwrap();
    assert_eq!(&buf, b"abcdefgh");
    // Committed: the size set, then a write past it in the same
    // transaction.
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    a.set_size(Some(&tx), 3).unwrap();
    a.write_at(Some(&tx), 4, b"z").unwrap();
    assert_eq!(a.size(Some(&tx)).unwrap(), 8);
    tx.commit().unwrap();
    tx.close().unwrap();
    assert_eq!(a.size(None).unwrap(), 5);
    let mut buf = [0xEEu8; 5];
    a.read_at(None, 0, &mut buf).unwrap();
    assert_eq!(&buf, b"abc\0z");
    // The punch of the last cell: the size ends before it at the commit,
    // as libdaos reads it from the extents that are left.
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    a.punch(Some(&tx), &[ArrayRange::new(4, 1)]).unwrap();
    assert_eq!(a.size(Some(&tx)).unwrap(), 5);
    tx.commit().unwrap();
    tx.close().unwrap();
    assert_eq!(a.size(None).unwrap(), 3);
    // A punch inside the array keeps the size; a smaller size whose last
    // cell was punched gets a zero cell there.
    a.punch(None, &[ArrayRange::new(1, 1)]).unwrap();
    assert_eq!(a.size(None).unwrap(), 3);
    a.set_size(None, 2).unwrap();
    assert_eq!(a.size(None).unwrap(), 2);
    let mut buf = [0xEEu8; 2];
    a.read_at(None, 0, &mut buf).unwrap();
    assert_eq!(&buf, b"a\0");
    // Chunks of 4 cells: size 0 in a transaction leaves a chunk that only
    // the transaction wrote, as libdaos lists the chunks a read sees.
    let b = c
        .array_open_with_attr(oid(&c, ObjectType::ArrayByte), OpenMode::ReadWrite, 1, 4)
        .unwrap();
    b.write_at(None, 0, b"a").unwrap();
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    b.write_at(Some(&tx), 7, b"x").unwrap();
    b.set_size(Some(&tx), 0).unwrap();
    tx.commit().unwrap();
    tx.close().unwrap();
    assert_eq!(b.size(None).unwrap(), 8);
    let mut buf = [0xEEu8; 8];
    assert_eq!(b.read_at_to_end(None, 0, &mut buf).unwrap(), 8);
    assert_eq!(&buf, b"\0\0\0\0\0\0\0x");
    // The end falls inside a listed chunk: the cells after it go, also
    // those the transaction wrote there.
    let byte_array = || {
        c.array_open_with_attr(oid(&c, ObjectType::ArrayByte), OpenMode::ReadWrite, 1, 4)
            .unwrap()
    };
    let d = byte_array();
    d.write_at(None, 0, b"ab").unwrap();
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    d.write_at(Some(&tx), 3, b"x").unwrap();
    d.set_size(Some(&tx), 2).unwrap();
    tx.commit().unwrap();
    tx.close().unwrap();
    assert_eq!(d.size(None).unwrap(), 2);
    // A first chunk emptied by size 0 stays listed and is emptied again.
    let e = byte_array();
    e.write_at(None, 0, b"ab").unwrap();
    e.set_size(None, 0).unwrap();
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    e.write_at(Some(&tx), 3, b"x").unwrap();
    e.set_size(Some(&tx), 0).unwrap();
    tx.commit().unwrap();
    tx.close().unwrap();
    assert_eq!(e.size(None).unwrap(), 0);
    // A chunk punched as a whole at a commit is no longer listed: a later
    // write there in a transaction stays.
    let p = byte_array();
    p.write_at(None, 0, b"abcdefgh").unwrap();
    for late in [false, true] {
        let mut tx = c.tx(TxMode::ReadWrite).unwrap();
        if late {
            p.write_at(Some(&tx), 5, b"y").unwrap();
        }
        p.set_size(Some(&tx), 2).unwrap();
        tx.commit().unwrap();
        tx.close().unwrap();
    }
    assert_eq!(p.size(None).unwrap(), 6);
    // A zero cell that cannot be made: nothing changes.
    let huge = c
        .array_open_with_attr(
            oid(&c, ObjectType::ArrayAttr),
            OpenMode::ReadWrite,
            1 << 60,
            64,
        )
        .unwrap();
    let r = huge.set_size(None, 5);
    assert!(
        matches!(&r, Err(Error::Daos { code, .. }) if code.value() == 1009),
        "{r:?}"
    );
    assert_eq!(huge.size(None).unwrap(), 0);
}

/// A byte array that became shorter after the snapshot. A request whose last
/// cell holds data in the snapshot is complete; any other is compared with
/// the size of the array now.
#[test]
fn snapshot_read_of_a_byte_array_counts_as_the_library() {
    let mem = backend();
    let c = cont(&mem, "snap-counts");
    let a = c
        .array_open_with_attr(
            oid(&c, ObjectType::ArrayByte),
            OpenMode::ReadWrite,
            1,
            1 << 20,
        )
        .unwrap();
    a.write_at(None, 0, b"abcd").unwrap();
    let s = c.create_snapshot().unwrap();
    a.set_size(None, 2).unwrap();
    let tx = c.snapshot_tx(s.epoch).unwrap();
    for (len, read, short) in [(4usize, 4u64, 0u64), (3, 3, 0), (6, 2, 4)] {
        let mut buf = [0xEEu8; 6];
        let n = a.read_at(Some(&tx), 0, &mut buf[..len]).unwrap();
        let n = n.counts().unwrap();
        assert_eq!((n.cells_read, n.short_read_cells), (read, short), "{len}");
        assert_eq!(buf[..len.min(4)], b"abcd"[..len.min(4)]);
    }
    drop(tx);
    let mut buf = [0u8; 4];
    let n = a.read_at(None, 0, &mut buf).unwrap().counts().unwrap();
    assert_eq!((n.cells_read, n.short_read_cells), (2, 2));

    // Several ranges, chunks of 4 cells, no data in cell 5. Ranges that
    // follow each other in one chunk are one fetch, and its last cell
    // counts; a range of another chunk between them makes two fetches, and
    // the first of them ends in the hole.
    let b = c
        .array_open_with_attr(oid(&c, ObjectType::ArrayByte), OpenMode::ReadWrite, 1, 4)
        .unwrap();
    b.write_at(None, 0, b"ab").unwrap();
    b.write_at(None, 4, b"e").unwrap();
    b.write_at(None, 6, b"gh").unwrap();
    let s = c.create_snapshot().unwrap();
    b.set_size(None, 2).unwrap();
    let tx = c.snapshot_tx(s.epoch).unwrap();
    let r = ArrayRange::new;
    for (ranges, read, short) in [
        (vec![r(4, 2), r(6, 2)], 4, 0),
        (vec![r(4, 2), r(0, 2), r(6, 2)], 2, 4),
        (vec![r(0, 2), r(4, 4)], 6, 0),
        (vec![r(4, 4), r(0, 4)], 8, 0),
        // The second range is as long as the chunk from the start of the
        // first one, so it is a fetch of its own.
        (vec![r(6, 2), r(4, 2)], 0, 4),
    ] {
        let mut buf = vec![0u8; ranges.iter().map(|r| r.len as usize).sum()];
        let n = b.read_ranges(Some(&tx), &ranges, &mut buf).unwrap();
        let n = n.counts().unwrap();
        assert_eq!(
            (n.cells_read, n.short_read_cells),
            (read, short),
            "{ranges:?}"
        );
    }
}

#[test]
fn snapshot_transaction_reads_old_value() {
    let mem = backend();
    let c = cont(&mem, "snap");
    let o = c
        .object(oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    o.put_single(None, b"d", b"a", b"old").unwrap();
    let s = c.create_snapshot().unwrap();
    o.put_single(None, b"d", b"a", b"new").unwrap();
    let tx = c.snapshot_tx(s.epoch).unwrap();
    assert!(tx.is_read_only());
    assert_eq!(
        o.get_single_vec(Some(&tx), b"d", b"a").unwrap().as_deref(),
        Some(&b"old"[..])
    );
    assert!(matches!(
        o.put_single(Some(&tx), b"d", b"a", b"x"),
        Err(Error::InvalidArgument(_))
    ));
    assert_eq!(o.dkeys_in(&tx).unwrap().count(), 1);
    tx.close().unwrap();
    assert_eq!(
        o.get_single_vec(None, b"d", b"a").unwrap().as_deref(),
        Some(&b"new"[..])
    );
}

#[test]
fn container_close_with_live_transaction_is_busy() {
    let mem = backend();
    let c = cont(&mem, "busy");
    let (to_main, from_tx) = mpsc::channel();
    let (to_tx, from_main) = mpsc::channel::<()>();
    let c2 = c.clone();
    let t = thread::spawn(move || {
        let tx = c2.tx(TxMode::ReadWrite).unwrap();
        to_main.send(()).unwrap();
        from_main.recv().unwrap();
        tx.close().unwrap();
    });
    from_tx.recv().unwrap();
    let aborts = mem.calls("daos_tx_abort") + mem.calls("daos_tx_close");
    match c.close(Duration::from_millis(100)) {
        Err(Error::Busy { transactions, .. }) => assert_eq!(transactions, 1),
        other => panic!("{other:?}"),
    }
    assert_eq!(
        mem.calls("daos_tx_abort") + mem.calls("daos_tx_close"),
        aborts,
        "the closing thread makes no tx call"
    );
    assert!(!c.is_closed());
    to_tx.send(()).unwrap();
    t.join().unwrap();
    c.close(T).unwrap();
}

#[test]
fn container_close_closes_every_handle() {
    let mem = backend();
    let c = cont(&mem, "close");
    let o = c
        .object(oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    let kv = c
        .kv(oid(&c, ObjectType::KvHashed), OpenMode::ReadWrite)
        .unwrap();
    let a = c.array_create(oid(&c, ObjectType::Array), 1, 1024).unwrap();
    let it = o.dkeys().unwrap();
    assert_eq!(mem.open_object_handles(), 3);
    c.close(T).unwrap();
    assert_eq!(mem.open_object_handles(), 0);
    assert_eq!(mem.open_container_handles(), 0);
    assert!(matches!(
        o.put_single(None, b"d", b"a", b"v"),
        Err(Error::Closed)
    ));
    assert!(matches!(kv.get(None, "k"), Err(Error::Closed)));
    assert!(matches!(a.size(None), Err(Error::Closed)));
    let closes = mem.calls("daos_obj_close");
    drop((o, kv, a, it));
    assert_eq!(
        mem.calls("daos_obj_close"),
        closes,
        "drops after close make no call"
    );
    assert!(matches!(
        c.object(ObjectId::new(1, 0), OpenMode::ReadOnly),
        Err(Error::Closed)
    ));
}

#[test]
fn objects_shared_between_threads() {
    let mem = backend();
    let c = cont(&mem, "mt");
    let o = c
        .object(oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    let hs: Vec<_> = (0..8u32)
        .map(|t| {
            let o = o.clone();
            thread::spawn(move || {
                for i in 0..50u32 {
                    let d = format!("t{t}-{i}");
                    o.put_single(None, d.as_bytes(), b"a", &i.to_le_bytes())
                        .unwrap();
                    let v = o.get_single_vec(None, d.as_bytes(), b"a").unwrap().unwrap();
                    assert_eq!(v, i.to_le_bytes());
                }
            })
        })
        .collect();
    for h in hs {
        h.join().unwrap();
    }
    assert_eq!(o.dkeys().unwrap().count(), 400);
    o.close().unwrap();
    assert_eq!(mem.open_object_handles(), 0);
}

#[test]
fn missing_group_is_reported_at_first_use_only_by_the_real_loader() {
    // The in-memory backend has every group; the lazy MissingSymbol path is
    // covered by tests/dlopen_mock.rs with a library that lacks daos_kv_*.
    let mem = backend();
    let c = cont(&mem, "g");
    assert!(c
        .kv(oid(&c, ObjectType::KvHashed), OpenMode::ReadWrite)
        .is_ok());
}

// -- close, fork and argument checks ----------------------------------------------

/// `Container::close` while a DFS call of its mount runs on another thread:
/// `Busy`, and nothing changed (no object, mount or container close); a
/// second close while still busy is `Busy` again; once the call ends a close
/// closes everything.
#[test]
fn container_close_with_dfs_call_in_flight_is_busy() {
    let mem = backend();
    let c = cont(&mem, "inflight");
    let dfs = c.mount_dfs().unwrap();
    dfs.write("/f", b"data").unwrap();
    let o = c
        .object(oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    o.put_single(None, b"d", b"a", b"v").unwrap();
    let pause = mem.pause_next("dfs_get_size");
    let f = dfs.open("/f").unwrap();
    let t = thread::spawn(move || f.size());
    assert!(pause.wait_entered(T));
    let ops = [
        "daos_cont_close",
        "dfs_umount",
        "daos_obj_close",
        "dfs_release",
    ];
    let before: Vec<u64> = ops.iter().map(|op| mem.calls(op)).collect();
    let start = Instant::now();
    match c.close(Duration::from_millis(100)) {
        Err(Error::Busy { in_flight, .. }) => assert_eq!(in_flight, 1),
        other => panic!("{other:?}"),
    }
    // One wait, not one for the container and another for the mount.
    assert!(
        start.elapsed() < Duration::from_millis(190),
        "{:?}",
        start.elapsed()
    );
    let after: Vec<u64> = ops.iter().map(|op| mem.calls(op)).collect();
    assert_eq!(before, after, "a Busy close changes nothing");
    assert!(!c.is_closed());
    assert!(!dfs.is_closed());
    assert_eq!(
        o.get_single_vec(None, b"d", b"a").unwrap().as_deref(),
        Some(&b"v"[..])
    );
    assert!(dfs.metadata("/f").unwrap().is_file());
    assert!(matches!(
        c.close(Duration::from_millis(20)),
        Err(Error::Busy { .. })
    ));
    pause.release();
    assert_eq!(t.join().unwrap().unwrap(), 4);
    c.close(T).unwrap();
    assert!(c.is_closed());
    assert!(dfs.is_closed());
    assert!(matches!(
        o.get_single_vec(None, b"d", b"a"),
        Err(Error::Closed)
    ));
    assert!(matches!(dfs.metadata("/f"), Err(Error::Closed)));
    assert_eq!(mem.open_mounts(), 0);
    assert_eq!(mem.open_object_handles(), 0);
    assert_eq!(mem.open_container_handles(), 0);
    assert_eq!(mem.open_pool_handles(), 0);
    c.close(T).unwrap(); // idempotent
}

/// A mount made while a container close waits is listed before the close
/// proceeds, so the close unmounts it.
#[test]
fn mount_during_container_close_is_unmounted() {
    let mem = backend();
    let c = cont(&mem, "mnt-close");
    let pause = mem.pause_next("dfs_mount");
    let c2 = c.clone();
    let m = thread::spawn(move || c2.mount_dfs());
    assert!(pause.wait_entered(T));
    let c3 = c.clone();
    let closer = thread::spawn(move || c3.close(T));
    thread::sleep(Duration::from_millis(50));
    pause.release();
    let dfs = m.join().unwrap().unwrap();
    closer.join().unwrap().unwrap();
    assert!(dfs.is_closed());
    assert_eq!(mem.open_mounts(), 0);
    assert_eq!(mem.open_container_handles(), 0);
}

/// `Dfs::connect` while a close of the shared container connection waits:
/// it waits for the outcome; after `Busy` it mounts on the live connection.
#[test]
fn dfs_connect_during_pending_container_close() {
    let mem = backend();
    let c = cont(&mem, "pending");
    let (to_main, from_tx) = mpsc::channel();
    let (to_tx, from_main) = mpsc::channel::<()>();
    let c2 = c.clone();
    let t = thread::spawn(move || {
        let tx = c2.tx(TxMode::ReadWrite).unwrap();
        to_main.send(()).unwrap();
        from_main.recv().unwrap();
        tx.close().unwrap();
    });
    from_tx.recv().unwrap();
    let c3 = c.clone();
    let closer = thread::spawn(move || c3.close(Duration::from_millis(300)));
    thread::sleep(Duration::from_millis(50));
    let dfs = Dfs::connect_mock_with(mem.clone(), &ConnectOptions::new("pool", "pending")).unwrap();
    assert!(matches!(
        closer.join().unwrap(),
        Err(Error::Busy {
            transactions: 1,
            ..
        })
    ));
    dfs.write("/x", b"1").unwrap();
    assert_eq!(dfs.container_handle().unwrap().as_raw(), c.as_raw());
    to_tx.send(()).unwrap();
    t.join().unwrap();
    c.close(T).unwrap();
    assert!(dfs.is_closed());
    assert_eq!(mem.open_container_handles(), 0);
}

/// A commit through a container handle that the servers forgot fails, and
/// the staged writes are not stored.
#[test]
fn commit_after_the_container_handle_is_gone_stores_nothing() {
    let mem = backend();
    let c = cont(&mem, "txgone");
    let id = oid(&c, ObjectType::KvHashed);
    let kv = c.kv(id, OpenMode::ReadWrite).unwrap();
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    kv.put(Some(&tx), "k", b"1").unwrap();
    mem.evict_container_handles();
    assert!(tx.commit().unwrap_err().is_no_handle());
    // A handle opened after the eviction reads the container.
    let opts = ContainerOptions::new("pool", "txgone").access(Access::ReadOnly);
    let seen = Container::open_mock(mem.clone(), &opts).unwrap();
    let ro = seen.kv(id, OpenMode::ReadOnly).unwrap();
    assert_eq!(ro.get(None, "k").unwrap(), None);
}

/// A transaction without a read or write has nothing to send: its commit succeeds
/// also after the servers forgot the container handle. One with reads sends them.
#[test]
fn an_empty_commit_succeeds_after_the_container_handle_is_gone() {
    let mem = backend();
    let c = cont(&mem, "txempty");
    let id = oid(&c, ObjectType::KvHashed);
    let kv = c.kv(id, OpenMode::ReadWrite).unwrap();
    let mut empty = c.tx(TxMode::ReadWrite).unwrap();
    let mut reads = c.tx(TxMode::ReadWrite).unwrap();
    assert_eq!(kv.get(Some(&reads), "k").unwrap(), None);
    mem.evict_container_handles();
    empty.commit().unwrap();
    assert!(reads.commit().unwrap_err().is_no_handle());
}

/// libdaos state rules (abort only while open, restart only after a
/// restart error, close always): `close` and `abort` after a restart error
/// or a failed commit succeed without a `daos_tx_abort` call.
#[test]
fn transaction_state_rules() {
    let mem = backend();
    let c = cont(&mem, "txstate");
    let kv = c
        .kv(oid(&c, ObjectType::KvHashed), OpenMode::ReadWrite)
        .unwrap();
    // Restart error from the commit, then close.
    mem.fail_next("daos_tx_commit", -2025);
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    kv.put(Some(&tx), "a", b"1").unwrap();
    assert!(tx.commit().unwrap_err().is_tx_restart());
    assert!(tx.needs_restart());
    let aborts = mem.calls("daos_tx_abort");
    tx.close().unwrap();
    assert_eq!(mem.calls("daos_tx_abort"), aborts);
    // Restart error from a data call, then abort: no call, no error.
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    mem.fail_next("daos_kv_put", -2025);
    assert!(kv.put(Some(&tx), "a", b"1").unwrap_err().is_tx_restart());
    tx.abort().unwrap();
    assert_eq!(mem.calls("daos_tx_abort"), aborts);
    assert!(matches!(tx.restart(), Err(Error::InvalidArgument(_))));
    assert!(matches!(
        kv.put(Some(&tx), "a", b"1"),
        Err(Error::InvalidArgument(_))
    ));
    tx.close().unwrap();
    // A commit that fails with another error: libdaos aborted it.
    mem.fail_next("daos_tx_commit", -2001);
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    kv.put(Some(&tx), "b", b"2").unwrap();
    assert!(tx.commit().is_err());
    assert!(!tx.needs_restart());
    assert!(matches!(
        kv.put(Some(&tx), "b", b"2"),
        Err(Error::InvalidArgument(_))
    ));
    assert!(matches!(tx.restart(), Err(Error::InvalidArgument(_))));
    tx.close().unwrap();
    assert_eq!(mem.calls("daos_tx_abort"), aborts);
    assert_eq!(kv.get(None, "b").unwrap(), None);
    // Restart of an open transaction is refused before any call.
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    let count = || ["daos_tx_open", "daos_tx_restart", "daos_tx_close"].map(|op| mem.calls(op));
    let calls = count();
    assert!(matches!(tx.restart(), Err(Error::InvalidArgument(_))));
    assert_eq!(count(), calls);
    // Abort of an open transaction calls daos_tx_abort once.
    tx.abort().unwrap();
    tx.abort().unwrap();
    assert_eq!(mem.calls("daos_tx_abort"), aborts + 1);
    tx.close().unwrap();
    assert_eq!(mem.open_transactions(), 0);
}

#[test]
fn transaction_with_edge_cases() {
    let mem = backend();
    let c = cont(&mem, "txedge");
    let kv = c
        .kv(oid(&c, ObjectType::KvHashed), OpenMode::ReadWrite)
        .unwrap();
    // The closure swallows a restart error of its transaction: restart.
    mem.fail_next("daos_kv_put", -2025);
    let mut runs = 0;
    c.transaction(TxMode::ReadWrite, |tx| {
        runs += 1;
        let _ = kv.put(Some(tx), "s", b"1");
        Ok(())
    })
    .unwrap();
    assert_eq!(runs, 2);
    assert_eq!(kv.get(None, "s").unwrap().as_deref(), Some(&b"1"[..]));
    // ... and with the restart limit reached: a restart error.
    mem.fail_next("daos_kv_put", -2025);
    let e = c
        .transaction_with(TxMode::ReadWrite, &TxOptions::new().max_restarts(0), |tx| {
            let _ = kv.put(Some(tx), "s", b"2");
            Ok(())
        })
        .unwrap_err();
    assert!(e.is_tx_restart(), "{e}");
    // A restart error that did not come from this transaction is returned
    // as it is, without a restart.
    let (opened, restarted) = (mem.calls("daos_tx_open"), mem.calls("daos_tx_restart"));
    mem.fail_next("daos_kv_put", -2025);
    let e = c
        .transaction(TxMode::ReadWrite, |_tx| kv.put(None, "z", b"1"))
        .unwrap_err();
    assert!(e.is_tx_restart(), "{e}");
    assert_eq!(mem.calls("daos_tx_open"), opened + 1);
    assert_eq!(mem.calls("daos_tx_restart"), restarted);
    assert_eq!(mem.open_transactions(), 0);
}

/// A write that libdaos would make wrongly at the place of an earlier one is not
/// made once a commit may have been applied.
#[test]
fn other_writes_after_a_commit_are_refused() {
    use daos::Tx;
    type Op<'a> = (&'a str, &'a dyn Fn(&Tx<'_>) -> daos::Result<()>);
    let mem = backend();
    let c = cont(&mem, "restarts");
    let id = |ty, class| oid_of(&c, ty, class);
    let o = c
        .object(
            id(ObjectType::MultiHashed, ObjectClass::S1),
            OpenMode::ReadWrite,
        )
        .unwrap();
    let kv = c
        .kv(
            id(ObjectType::KvHashed, ObjectClass::S1),
            OpenMode::ReadWrite,
        )
        .unwrap();
    let a = c
        .array_create(id(ObjectType::Array, ObjectClass::S1), 1, 64)
        .unwrap();
    let coded = c
        .kv(
            id(ObjectType::KvHashed, ObjectClass::EC_2P1G1),
            OpenMode::ReadWrite,
        )
        .unwrap();
    let coded_cells = c
        .array_create(id(ObjectType::Array, ObjectClass::EC_2P1G1), 1, 64)
        .unwrap();
    let large = vec![7u8; 8192];
    let cells = [ArrayRange::new(0, 16)];
    let value: Op<'_> = ("daos_obj_update", &|tx| {
        o.put_single(Some(tx), b"d", b"a", b"v")
    });
    let value_large: Op<'_> = ("daos_obj_update", &|tx| {
        o.put_single(Some(tx), b"d", b"a", &large)
    });
    let records: Op<'_> = ("daos_obj_update", &|tx| {
        o.write_records(Some(tx), b"d", b"r", 4, 0, &[1; 64])
    });
    let several: Op<'_> = ("daos_obj_update", &|tx| {
        o.update(b"d")
            .single(b"a", &large[..3000])
            .records(b"r", 1, &[Recx::new(0, 3000)], &large[..3000])
            .tx(tx)
            .execute()
    });
    let akey: Op<'_> = ("daos_obj_punch_akeys", &|tx| {
        o.punch_akeys(Some(tx), b"d", &[b"a"])
    });
    let dkey: Op<'_> = ("daos_obj_punch_dkeys", &|tx| {
        o.punch_dkeys(Some(tx), &[b"d"])
    });
    let object: Op<'_> = ("daos_obj_punch", &|tx| o.punch(Some(tx)));
    let put: Op<'_> = ("daos_kv_put", &|tx| kv.put(Some(tx), "k", b"v"));
    let put_large: Op<'_> = ("daos_kv_put", &|tx| kv.put(Some(tx), "k", &large));
    let remove: Op<'_> = ("daos_kv_remove", &|tx| kv.remove(Some(tx), "k"));
    let kv_end: Op<'_> = ("daos_kv_destroy", &|tx| kv.clone().destroy(Some(tx)));
    let write: Op<'_> = ("daos_array_write", &|tx| a.write_at(Some(tx), 0, &[1; 16]));
    let write_across: Op<'_> = ("daos_array_write", &|tx| a.write_at(Some(tx), 56, &[1; 16]));
    let punch: Op<'_> = ("daos_array_punch", &|tx| a.punch(Some(tx), &cells));
    let size: Op<'_> = ("daos_array_set_size", &|tx| a.set_size(Some(tx), 10));
    let array_end: Op<'_> = ("daos_array_destroy", &|tx| a.clone().destroy(Some(tx)));
    // An object with erasure code.
    let ec_put: Op<'_> = ("daos_kv_put", &|tx| coded.put(Some(tx), "k", b"v"));
    let ec_punch: Op<'_> = ("daos_array_punch", &|tx| {
        coded_cells.punch(Some(tx), &cells)
    });

    for (first, then, good) in [
        (value, value, true),
        (value, put, true),
        (value, value_large, true),
        (value, akey, true),
        (value, punch, true),
        (value, dkey, false),
        (value, object, false),
        (value, remove, false),
        (value, kv_end, false),
        (value, array_end, false),
        (value, size, false),
        (value, write_across, false),
        (put, remove, false),
        (remove, put, true),
        (remove, size, false),
        (remove, dkey, true),
        (akey, dkey, false),
        (akey, records, true),
        (value_large, value, false),
        (value_large, records, false),
        (value_large, put_large, true),
        (put_large, put, false),
        (several, write, false),
        (several, value_large, true),
        (punch, punch, true),
        (punch, write, false),
        (punch, put, false),
        (punch, records, false),
        (punch, value_large, true),
        (punch, akey, true),
        (write, punch, true),
        (write, write, true),
        (write_across, write_across, true),
        (write_across, write, false),
        (size, size, false),
        (size, write, false),
        (size, akey, true),
        (put, ec_put, true),
        (ec_put, ec_put, true),
        (ec_put, put, false),
        (ec_put, value_large, false),
        (ec_punch, ec_punch, true),
        (ec_punch, ec_put, false),
        (ec_punch, punch, false),
        (punch, ec_punch, false),
    ] {
        let what = format!("{} then {}", first.0, then.0);
        let mut tx = c.tx(TxMode::ReadWrite).unwrap();
        first.1(&tx).unwrap();
        mem.fail_next("daos_tx_commit", -2025);
        assert!(tx.commit().unwrap_err().is_tx_restart());
        tx.restart().unwrap();
        let made = mem.calls(then.0);
        // What the crate reads through a handle before it writes.
        let reads =
            || ["daos_kv_get", "daos_obj_fetch", "daos_array_get_size"].map(|op| mem.calls(op));
        let before = reads();
        let r = then.1(&tx);
        assert_eq!(mem.calls(then.0) - made, u64::from(good), "{what}");
        assert!(good || reads() == before, "{what}");
        if good {
            r.unwrap();
            tx.abort().unwrap();
            // Whether it can be closed then is tested with the transaction.
            drop(tx);
            continue;
        }
        let e = r.unwrap_err();
        assert!(
            matches!(
                e,
                Error::Unconfirmed {
                    op: "daos_tx_commit",
                    ..
                }
            ),
            "{what}: {e:?}"
        );
        // Nothing else goes either, also what would be good.
        let calls = [
            "daos_tx_restart",
            "daos_tx_commit",
            "daos_tx_abort",
            "daos_tx_hdl2epoch",
            "daos_kv_get",
            first.0,
        ];
        let before = calls.map(|op| mem.calls(op));
        assert!(!tx.needs_restart());
        assert!(tx.commit().unwrap_err().is_unconfirmed());
        assert!(tx.restart().unwrap_err().is_unconfirmed());
        assert!(tx.abort().unwrap_err().is_unconfirmed());
        assert!(tx.epoch().unwrap_err().is_unconfirmed());
        assert!(kv.get(Some(&tx), "k").unwrap_err().is_unconfirmed());
        assert!(first.1(&tx).unwrap_err().is_unconfirmed());
        assert_eq!(calls.map(|op| mem.calls(op)), before, "{what}");
        tx.close().unwrap();
    }

    // Before a commit a restart has nothing of the old writes: all go.
    for (first, then) in [(punch, write), (value, dkey), (value_large, value)] {
        let mut tx = c.tx(TxMode::ReadWrite).unwrap();
        first.1(&tx).unwrap();
        mem.fail_next("daos_kv_get", -2025);
        assert!(kv.get(Some(&tx), "k").unwrap_err().is_tx_restart());
        tx.restart().unwrap();
        then.1(&tx).unwrap();
        tx.commit().unwrap();
        tx.close().unwrap();
    }

    // After one it does, also when a read asks for the next one.
    for (then, good) in [(value, true), (dkey, false)] {
        let mut tx = c.tx(TxMode::ReadWrite).unwrap();
        value.1(&tx).unwrap();
        mem.fail_next("daos_tx_commit", -2025);
        assert!(tx.commit().unwrap_err().is_tx_restart());
        tx.restart().unwrap();
        mem.fail_next("daos_kv_get", -2025);
        assert!(kv.get(Some(&tx), "k").unwrap_err().is_tx_restart());
        tx.restart().unwrap();
        let made = mem.calls(then.0);
        assert_eq!(then.1(&tx).is_ok(), good, "{}", then.0);
        assert_eq!(mem.calls(then.0) - made, u64::from(good), "{}", then.0);
        tx.close().unwrap();
    }

    // The closure form returns the error, and stores nothing of that run.
    o.punch(None).unwrap();
    o.put_single(None, b"d", b"a", b"there").unwrap();
    mem.fail_next("daos_tx_commit", -2025);
    let mut runs = 0;
    let e = c
        .transaction(TxMode::ReadWrite, |tx| {
            runs += 1;
            kv.put(Some(tx), "other", b"v")?;
            match runs {
                1 => value.1(tx),
                _ => dkey.1(tx),
            }
        })
        .unwrap_err();
    assert!(e.is_unconfirmed(), "{e}");
    assert_eq!(runs, 2);
    assert_eq!(kv.get(None, "other").unwrap(), None);
    let mut b = [0u8; 5];
    o.get_single(None, b"d", b"a", &mut b).unwrap();
    assert_eq!(&b, b"there");
}

/// What one request of an array write carries decides whether the transaction can be
/// closed after the same write in a second run. When this write fails, some of its
/// requests can be there, but not when it is only one.
#[test]
fn a_write_over_small_chunks_leaves_nothing_behind() {
    for (chunk, fails, busy) in [
        (4096, false, false),
        (4096, true, false),
        (5000, false, true),
        (5000, true, true),
        (1 << 16, false, true),
        (1 << 16, true, false),
    ] {
        let mem = backend();
        let c = cont(&mem, "chunks");
        let a = c
            .array_create(oid(&c, ObjectType::Array), 1, chunk)
            .unwrap();
        let mut tx = c.tx(TxMode::ReadWrite).unwrap();
        let write = |tx: &daos::tx::Tx<'_>| a.write_at(Some(tx), 0, &[1; 8192]);
        write(&tx).unwrap();
        mem.fail_next("daos_tx_commit", -2025);
        assert!(tx.commit().unwrap_err().is_tx_restart());
        tx.restart().unwrap();
        if fails {
            mem.fail_next("daos_array_write", -1003);
        }
        assert_eq!(write(&tx).is_err(), fails);
        let r = tx.close();
        assert_eq!(r.is_err(), busy, "{chunk} {fails}: {r:?}");
        assert_eq!(mem.calls("daos_tx_close"), u64::from(!busy));
    }
}

/// Zero-cell array requests and empty punch lists go through the fork,
/// handle and transaction checks before the no-op.
#[test]
fn empty_requests_are_checked_first() {
    let mem = backend();
    let c = cont(&mem, "empty");
    let a = c.array_create(oid(&c, ObjectType::Array), 1, 64).unwrap();
    let o = c
        .object(oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    tx.commit().unwrap();
    let not_open = |r: daos::Result<()>| matches!(r, Err(Error::InvalidArgument(_)));
    assert!(not_open(a.write_at(Some(&tx), 0, &[])));
    assert!(not_open(a.read_at(Some(&tx), 0, &mut []).map(|_| ())));
    assert!(not_open(a.write_ranges(Some(&tx), &[], &[])));
    assert!(not_open(a.punch(Some(&tx), &[])));
    assert!(not_open(o.punch_dkeys(Some(&tx), &[])));
    assert!(not_open(o.punch_akeys(Some(&tx), b"d", &[])));
    tx.close().unwrap();
    // Still no call for a valid empty request.
    a.write_at(None, 0, &[]).unwrap();
    o.punch_dkeys(None, &[]).unwrap();
    assert_eq!(mem.calls("daos_array_write"), 0);
    assert_eq!(mem.calls("daos_obj_punch_dkeys"), 0);
    c.close(T).unwrap();
    let closed = |r: daos::Result<()>| matches!(r, Err(Error::Closed));
    assert!(closed(a.write_at(None, 0, &[])));
    assert!(closed(a.read_at(None, 0, &mut []).map(|_| ())));
    assert!(closed(a.read_ranges(None, &[], &mut []).map(|_| ())));
    assert!(closed(a.punch(None, &[])));
    assert!(closed(o.punch_dkeys(None, &[])));
    assert!(closed(o.punch_akeys(None, b"d", &[])));
}

/// `batch_size` after the first key: the keys of the batch already fetched
/// are still returned, the new sizes apply from the next refill.
#[test]
fn batch_size_after_iteration_started() {
    let mem = backend();
    let c = cont(&mem, "batch");
    let o = c
        .object(oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    let mut want: Vec<Vec<u8>> = (0..40)
        .map(|i| format!("key-{i:04}").into_bytes())
        .collect();
    for k in &want {
        o.put_single(None, k, b"a", b"v").unwrap();
    }
    let mut it = o.dkeys().unwrap().batch_size(10, 4096);
    let mut got: Vec<Vec<u8>> = it.by_ref().take(3).map(Result::unwrap).collect();
    let lists = mem.calls("daos_obj_list_dkey");
    assert_eq!(lists, 1);
    let it = it.batch_size(2, 64);
    got.extend(it.map(Result::unwrap));
    got.sort();
    want.sort();
    assert_eq!(got, want);
    // The 7 keys left of the first batch, then 30 keys at 2 per refill.
    assert!(mem.calls("daos_obj_list_dkey") - lists >= 15);
}

#[test]
fn object_class_names_through_the_container() {
    let mem = backend();
    let c = cont(&mem, "class");
    assert_eq!(c.class_from_name("S1").unwrap(), ObjectClass::S1);
    assert_eq!(c.class_name(ObjectClass::S1).unwrap(), "S1");
    assert!(matches!(
        c.class_from_name("NO_SUCH_CLASS"),
        Err(Error::InvalidArgument(_))
    ));
}

#[test]
fn kv_key_that_is_not_utf8() {
    let mem = backend();
    let c = cont(&mem, "utf8");
    let id = oid(&c, ObjectType::KvHashed);
    let kv = c.kv(id, OpenMode::ReadWrite).unwrap();
    kv.put(None, "ok", b"1").unwrap();
    let o = c.object(id, OpenMode::ReadWrite).unwrap();
    o.put_single(None, b"\xff\xfe", KV_AKEY, b"2").unwrap();
    let mut bad = Vec::new();
    let mut good = Vec::new();
    for k in kv.keys().unwrap() {
        match k {
            Ok(s) => good.push(s),
            Err(e @ Error::NotUtf8 { .. }) => {
                assert_eq!(e.kind(), std::io::ErrorKind::InvalidData);
                if let Error::NotUtf8 { bytes, .. } = e {
                    bad.push(bytes);
                }
            }
            Err(e) => panic!("{e}"),
        }
    }
    assert_eq!(good, ["ok"]);
    assert_eq!(bad, [b"\xff\xfe".to_vec()]);
    // The object API reads it.
    assert_eq!(
        o.get_single_vec(None, &bad[0], KV_AKEY).unwrap().as_deref(),
        Some(&b"2"[..])
    );
}

// -- error classes ------------------------------------------------------------------

/// The injected DER code came back from the named operation.
fn injected(e: &Error, op: &str, rc: i32) {
    match e {
        Error::Daos { op: got, .. } => assert_eq!(*got, op, "{e}"),
        other => panic!("expected a libdaos error from {op}: {other:?}"),
    }
    assert_eq!(e.der(), Some(daos::DerCode::from_rc(rc)), "{e}");
}

#[test]
fn error_classes_from_der_codes() {
    use daos::ErrorClass;
    let mem = backend();
    let c = cont(&mem, "classes");
    let o = c
        .object(oid(&c, ObjectType::MultiHashed), OpenMode::ReadWrite)
        .unwrap();
    o.put_single(None, b"d", b"a", b"v").unwrap();
    let kv = c
        .kv(oid(&c, ObjectType::KvHashed), OpenMode::ReadWrite)
        .unwrap();
    kv.put(None, "k", b"v").unwrap();
    let a = c.array_create(oid(&c, ObjectType::Array), 1, 64).unwrap();
    a.write_at(None, 0, b"array").unwrap();
    type Action<'a> = Box<dyn Fn() -> daos::Result<()> + 'a>;
    let actions: Vec<(&str, Action)> = vec![
        (
            "daos_obj_fetch",
            Box::new(|| o.get_single_vec(None, b"d", b"a").map(drop)),
        ),
        ("daos_kv_get", Box::new(|| kv.get(None, "k").map(drop))),
        (
            "daos_array_read",
            Box::new(|| a.read_at(None, 0, &mut [0u8; 5]).map(drop)),
        ),
    ];
    let cases = [
        (-1002, ErrorClass::StaleHandle),
        (-1011, ErrorClass::TimedOut),
        (-1006, ErrorClass::Unreachable),
        (-1013, ErrorClass::TryAgain),
        (-2018, ErrorClass::TryAgain),
        (-1012, ErrorClass::Busy),
        (-2021, ErrorClass::DataIntegrity),
        (-2026, ErrorClass::DataIntegrity),
        (-1010, ErrorClass::Unsupported),
    ];
    for (op, act) in &actions {
        for (rc, class) in cases {
            mem.fail_next(op, rc);
            let e = act().unwrap_err();
            injected(&e, op, rc);
            assert_eq!(e.class(), class, "{e}");
            assert_eq!(e.scope(), daos::ErrorScope::Object, "{e}");
            assert_eq!(e.missing_resource(), None, "{e}");
            assert_eq!(e.is_busy(), class == ErrorClass::Busy, "{e}");
            assert_eq!(e.is_no_handle(), rc == -1002, "{e}");
            assert_eq!(e.may_be_stale_handle(), rc == -1002, "{e}");
            let transient = matches!(
                class,
                ErrorClass::TimedOut
                    | ErrorClass::Unreachable
                    | ErrorClass::TryAgain
                    | ErrorClass::Busy
            );
            assert_eq!(e.is_transient(), transient, "{e}");
        }
    }
    // Container and pool connects. The in-memory backend keys its
    // injections by the exported symbols; the error names the header call.
    let fresh = backend();
    fresh.fail_next("daos_cont_open2", -2050);
    let e = Container::open_mock(fresh.clone(), &ContainerOptions::new("pool", "c")).unwrap_err();
    injected(&e, "daos_cont_open", -2050);
    assert_eq!(e.class(), ErrorClass::NotFound);
    assert!(!e.is_not_found(), "DAOS maps DER_CONT_NONEXIST to EIO");
    assert_eq!(e.scope(), daos::ErrorScope::Container);
    assert_eq!(e.missing_resource(), Some(daos::ErrorScope::Container));
    let fresh = backend();
    fresh.fail_next("daos_pool_connect2", -1005);
    let e = Pool::connect_mock(fresh.clone(), &PoolOptions::new("pool")).unwrap_err();
    injected(&e, "daos_pool_connect", -1005);
    assert_eq!(e.class(), ErrorClass::NotFound);
    assert!(e.is_not_found());
    assert_eq!(e.scope(), daos::ErrorScope::Pool);
    assert_eq!(e.missing_resource(), None);
}

#[test]
fn tx_restart_is_not_transient() {
    use daos::ErrorClass;
    let mem = backend();
    let c = cont(&mem, "txclass");
    let kv = c
        .kv(oid(&c, ObjectType::KvHashed), OpenMode::ReadWrite)
        .unwrap();
    // Restart reported by the data call.
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    mem.fail_next("daos_kv_put", -2025);
    let e = kv.put(Some(&tx), "a", b"1").unwrap_err();
    injected(&e, "daos_kv_put", -2025);
    assert!(e.is_tx_restart());
    assert_eq!(e.class(), ErrorClass::TxRestart);
    assert_eq!(e.scope(), daos::ErrorScope::Object);
    assert!(!e.is_transient());
    // The next call on the same transaction is refused until the restart.
    let e = kv.put(Some(&tx), "a", b"1").unwrap_err();
    assert!(matches!(e, Error::InvalidArgument(_)), "{e}");
    assert_eq!(e.class(), ErrorClass::InvalidInput);
    tx.restart().unwrap();
    kv.put(Some(&tx), "a", b"1").unwrap();
    tx.commit().unwrap();
    tx.close().unwrap();
    // Restart reported by the commit.
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    kv.put(Some(&tx), "b", b"2").unwrap();
    mem.fail_next("daos_tx_commit", -2025);
    let e = tx.commit().unwrap_err();
    injected(&e, "daos_tx_commit", -2025);
    assert!(e.is_tx_restart());
    assert_eq!(e.class(), ErrorClass::TxRestart);
    assert_eq!(e.scope(), daos::ErrorScope::Transaction);
    assert!(!e.is_transient());
    tx.close().unwrap();
}

#[test]
fn kv_get_of_a_missing_key_is_none() {
    let mem = backend();
    let c = cont(&mem, "kvnone");
    let kv = c
        .kv(oid(&c, ObjectType::KvHashed), OpenMode::ReadWrite)
        .unwrap();
    assert_eq!(kv.get(None, "absent").unwrap(), None);
}

#[test]
fn kv_error_has_object_scope() {
    let mem = backend();
    let c = cont(&mem, "kvscope");
    let kv = c
        .kv(oid(&c, ObjectType::KvHashed), OpenMode::ReadWrite)
        .unwrap();
    mem.fail_next("daos_kv_get", -1011);
    let e = kv.get(None, "k").unwrap_err();
    injected(&e, "daos_kv_get", -1011);
    assert_eq!(e.der(), Some(daos::DerCode::TIMEDOUT));
    assert_eq!(e.scope(), daos::ErrorScope::Object);
    assert_eq!(e.class(), daos::ErrorClass::TimedOut);
}

// -- generations and retirement -------------------------------------------------

fn mock_pool(mem: &Arc<MemDaos>) -> Pool {
    Pool::connect_mock(mem.clone(), &PoolOptions::new("mock")).unwrap()
}

fn mock_cont(mem: &Arc<MemDaos>) -> Container {
    Container::open_mock(mem.clone(), &ContainerOptions::new("mock", "mock")).unwrap()
}

#[test]
fn generations_are_distinct_and_stable() {
    let mem = backend();
    let dfs = Dfs::connect_mock(mem.clone()).unwrap();
    let cont = dfs.container_handle().unwrap();
    let pool = dfs.pool_handle().unwrap();
    let (p, c, m) = (pool.generation(), cont.generation(), dfs.generation());
    assert!(p != c && c != m && p != m, "{p} {c} {m}");
    assert_eq!(dfs.clone().generation(), m);
    assert_eq!(cont.clone().generation(), c);
    assert_eq!(pool.clone().generation(), p);
    assert_eq!(Dfs::connect_mock(mem.clone()).unwrap().generation(), m);
    assert_eq!(mock_cont(&mem).generation(), c);
    assert_eq!(mock_pool(&mem).generation(), p);
    assert_eq!(cont.mount_dfs().unwrap().generation(), m);
    assert!(!dfs.is_retired() && !cont.is_retired() && !pool.is_retired());
}

#[test]
fn retired_mount_is_not_reused_and_keeps_working() {
    let mem = backend();
    let cont = mock_cont(&mem);
    let d1 = cont.mount_dfs().unwrap();
    d1.retire();
    assert!(d1.is_retired());
    d1.write("/a", b"1").unwrap();
    assert_eq!(d1.read("/a").unwrap(), b"1");
    let d2 = cont.mount_dfs().unwrap();
    assert!(d2.generation() > d1.generation());
    assert!(!d2.is_retired());
    assert!(!cont.is_retired());
    assert!(!cont.pool().unwrap().is_retired());
    assert_eq!(mem.calls("dfs_mount"), 2);
    let d3 = Dfs::connect_mock(mem.clone()).unwrap();
    assert_eq!(d3.generation(), d2.generation());
    d1.close(T).unwrap();
    assert_eq!(d2.read("/a").unwrap(), b"1");
}

#[test]
fn retiring_a_container_covers_its_mounts_only() {
    let mem = backend();
    let pool = mock_pool(&mem);
    let a = pool.open_container("a").unwrap();
    let b = pool.open_container("b").unwrap();
    let (ma, mb) = (a.mount_dfs().unwrap(), b.mount_dfs().unwrap());
    a.retire();
    assert!(a.is_retired() && ma.is_retired());
    assert!(!b.is_retired() && !mb.is_retired() && !pool.is_retired());
    let a2 = pool.open_container("a").unwrap();
    assert!(a2.generation() > a.generation());
    assert_eq!(a2.pool().unwrap().generation(), pool.generation());
    let mounts = mem.calls("dfs_mount");
    assert!(matches!(a.mount_dfs(), Err(Error::Closed)));
    assert_eq!(mem.calls("dfs_mount"), mounts);
    ma.write("/x", b"2").unwrap();
    assert_eq!(mb.read("/x").unwrap(), b"2");
    a.query().unwrap();
}

#[test]
fn retiring_a_pool_covers_everything_below() {
    let mem = backend();
    let pool = mock_pool(&mem);
    let a = pool.open_container("a").unwrap();
    let b = pool.open_container("b").unwrap();
    let (ma, mb) = (a.mount_dfs().unwrap(), b.mount_dfs().unwrap());
    pool.retire();
    assert!(pool.is_retired());
    assert!(a.is_retired() && b.is_retired() && ma.is_retired() && mb.is_retired());
    let p2 = mock_pool(&mem);
    assert!(p2.generation() > pool.generation());
    assert!(!p2.is_retired());
    let opens = mem.calls("daos_cont_open2");
    assert!(matches!(pool.open_container("a"), Err(Error::Closed)));
    assert_eq!(mem.calls("daos_cont_open2"), opens);
    pool.query().unwrap();
    ma.write("/y", b"3").unwrap();
    assert!(p2.open_container("a").unwrap().generation() > a.generation());
}

#[test]
fn repeated_retire_of_an_old_mount_leaves_the_new_one() {
    let mem = backend();
    let cont = mock_cont(&mem);
    let d1 = cont.mount_dfs().unwrap();
    d1.retire();
    let d2 = cont.mount_dfs().unwrap();
    d1.retire();
    let d3 = cont.mount_dfs().unwrap();
    assert_eq!(d3.generation(), d2.generation());
    assert!(!d2.is_retired());
    assert_eq!(mem.calls("dfs_mount"), 2);
}

#[test]
fn repeated_retire_of_an_old_parent_leaves_its_successor() {
    let mem = backend();
    let c1 = mock_cont(&mem);
    c1.retire();
    let c2 = mock_cont(&mem);
    assert!(c2.generation() > c1.generation());
    let m2 = c2.mount_dfs().unwrap();
    c1.retire();
    assert_eq!(mock_cont(&mem).generation(), c2.generation());
    assert_eq!(c2.mount_dfs().unwrap().generation(), m2.generation());
    assert!(!c2.is_retired() && !m2.is_retired());
}

#[test]
fn retire_leaves_a_kept_connection_and_opens_a_new_one() {
    let mem = backend();
    let c1 = mock_cont(&mem);
    mem.fail_next("dfs_umount", libc::EIO);
    drop(c1.mount_dfs().unwrap());
    let kept = c1.close(T).unwrap_err();
    assert_eq!(kept.raw_os_error(), Some(libc::EIO));
    c1.retire();
    let c2 = mock_cont(&mem);
    assert!(c2.generation() > c1.generation());
    let d = c2.mount_dfs().unwrap();
    d.write("/k", b"4").unwrap();
    drop(d);
    c2.close(T).unwrap();
    assert_eq!(c1.close(T).unwrap_err().raw_os_error(), Some(libc::EIO));
}

#[test]
fn container_hints_reach_the_create_call() {
    let mem = backend();
    let pool = Pool::connect_mock(mem.clone(), &PoolOptions::new("pool")).unwrap();
    let posix = || ContainerCreate::new().layout(Layout::Posix);
    // The longest string the field holds next to its terminator.
    let longest = format!("file:single,dir:max,{}", "x".repeat(107));
    assert_eq!(longest.len(), 127);
    // With a label and without one: both creation calls carry the hints.
    let labelled = pool
        .create_container(&posix().label("hinted").hints("file:single,dir:max"))
        .unwrap();
    let unlabelled = pool
        .create_container(&posix().hints(longest.clone()))
        .unwrap();
    assert_eq!(mem.calls("dfs_cont_create_with_label"), 1);
    assert_eq!(mem.calls("dfs_cont_create"), 1);
    let read_back = |name: &str| {
        let dfs = Dfs::connect_mock_with(mem.clone(), &ConnectOptions::new("pool", name)).unwrap();
        let hints = dfs.attributes().unwrap().hints;
        dfs.close(T).unwrap();
        hints
    };
    assert_eq!(read_back("hinted"), "file:single,dir:max");
    assert_eq!(read_back(&labelled.to_string()), "file:single,dir:max");
    assert_eq!(read_back(&unlabelled.to_string()), longest);
    // No hints and empty hints are the same.
    pool.create_container(&posix().label("plain-posix"))
        .unwrap();
    pool.create_container(&posix().label("empty-hints").hints(""))
        .unwrap();
    assert_eq!(read_back("plain-posix"), "");
    assert_eq!(read_back("empty-hints"), "");

    // Refused before any call: too long, a NUL byte, not a POSIX container.
    let calls = mem.calls("dfs_cont_create_with_label") + mem.calls("daos_cont_create_with_label");
    for bad in [
        posix().label("too-long").hints(format!("{longest}y")),
        posix().label("nul").hints("file:single\0dir:max"),
        ContainerCreate::new()
            .label("not-posix")
            .hints("file:single"),
        ContainerCreate::new().label("not-posix").hints(""),
        ContainerCreate::new()
            .label("not-posix")
            .layout(Layout::Hdf5)
            .hints("dir:max"),
    ] {
        let r = pool.create_container(&bad);
        assert!(matches!(r, Err(Error::InvalidArgument(_))), "{r:?}");
    }
    assert_eq!(
        mem.calls("dfs_cont_create_with_label") + mem.calls("daos_cont_create_with_label"),
        calls
    );
    for name in ["too-long", "nul", "not-posix"] {
        assert!(!pool
            .list_containers()
            .unwrap()
            .iter()
            .any(|c| c.label == name));
    }
}
