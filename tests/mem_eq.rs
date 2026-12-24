// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Asynchronous file reads and writes over the in-memory backend (features
//! `mock` and `eq`). No DAOS needed.

use std::sync::Arc;
use std::time::Duration;

use daos::eq::{Done, Eq, EqOptions, Op, Reaper, Waited};
use daos::mock::{CompletionOrder, MemDfs};
use daos::Dfs;

const T5: Duration = Duration::from_secs(5);
const MODES: [Reaper; 2] = [Reaper::Thread, Reaper::Caller];

fn pattern(n: usize, seed: u8) -> Vec<u8> {
    (0..n)
        .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed) ^ (i >> 8) as u8)
        .collect()
}

fn done<T: std::fmt::Debug, B>(op: Op<T, B>) -> Done<T, B> {
    match op.wait(T5) {
        Waited::Done(d) => d,
        other => panic!("{other:?}"),
    }
}

fn queue(mem: &Arc<MemDfs>, mode: Reaper) -> Eq {
    Eq::new_mock(mem.clone(), &EqOptions::new().reaper(mode)).unwrap()
}

#[test]
fn read_and_write_match_the_blocking_calls() {
    const BASE: usize = 8192;
    for mode in MODES {
        let mem = Arc::new(MemDfs::new());
        let dfs = Dfs::connect_mock(mem.clone()).unwrap();
        let eq = queue(&mem, mode);
        for len in [1, 4096, (1 << 20) + 3] {
            for off in [0, 100, BASE + 10] {
                let a = dfs.create("/a").unwrap();
                let b = dfs.create("/b").unwrap();
                a.write_all_at(&pattern(BASE, 1), 0).unwrap();
                b.write_all_at(&pattern(BASE, 1), 0).unwrap();
                // Writes.
                let data = pattern(len, 2);
                let p = data.as_ptr();
                let d = done(eq.write_at(&a, data, off as u64).unwrap());
                d.result.unwrap();
                assert_eq!(d.buf.as_ptr(), p);
                b.write_all_at(&d.buf, off as u64).unwrap();
                assert_eq!(a.size().unwrap(), b.size().unwrap());
                assert_eq!(dfs.read("/a").unwrap(), dfs.read("/b").unwrap());
                // Reads.
                let buf = vec![0u8; len];
                let p = buf.as_ptr();
                let d = done(eq.read_at(&a, buf, off as u64).unwrap());
                let mut blocking = vec![0u8; len];
                let n = b.read_at(&mut blocking, off as u64).unwrap();
                assert_eq!(d.result.unwrap(), n, "{len} at {off}");
                assert_eq!(d.buf[..n], blocking[..n]);
                assert_eq!(d.buf.as_ptr(), p);
                drop((a, b));
                dfs.remove_file("/a").unwrap();
                dfs.remove_file("/b").unwrap();
            }
            // Past the end of the file: 0 bytes, as the blocking call.
            let a = dfs.create("/c").unwrap();
            let d = done(eq.read_at(&a, vec![0u8; len], 10).unwrap());
            assert_eq!(d.result.unwrap(), a.read_at(&mut [0u8; 4], 10).unwrap());
            drop(a);
            dfs.remove_file("/c").unwrap();
        }
        eq.close(T5).unwrap();
    }
}

#[test]
fn provided_buffer_kinds() {
    let mem = Arc::new(MemDfs::new());
    let dfs = Dfs::connect_mock(mem.clone()).unwrap();
    let f = dfs.create("/f").unwrap();
    let eq = queue(&mem, Reaper::Caller);
    done(eq.write_at(&f, pattern(64, 3), 0).unwrap())
        .result
        .unwrap();
    let boxed: Box<[u8]> = pattern(8, 4).into_boxed_slice();
    done(eq.write_at(&f, boxed, 64).unwrap()).result.unwrap();
    let shared: Arc<[u8]> = Arc::from(pattern(8, 5));
    let back = done(eq.write_at(&f, shared.clone(), 72).unwrap());
    back.result.unwrap();
    assert!(Arc::ptr_eq(&back.buf, &shared));
    static TAIL: [u8; 4] = [9, 8, 7, 6];
    done(eq.write_at(&f, &TAIL[..], 80).unwrap())
        .result
        .unwrap();
    let mut expect = pattern(64, 3);
    expect.extend(pattern(8, 4));
    expect.extend(pattern(8, 5));
    expect.extend(TAIL);
    assert_eq!(dfs.read("/f").unwrap(), expect);
    // Read into a Box and a Vec; the Vec handed back is grown and used
    // again with its new address and length.
    let d = done(eq.read_at(&f, vec![0u8; 16].into_boxed_slice(), 0).unwrap());
    assert_eq!(d.result.unwrap(), 16);
    assert_eq!(&*d.buf, &expect[..16]);
    let d = done(eq.read_at(&f, vec![0u8; 8], 0).unwrap());
    assert_eq!(d.result.unwrap(), 8);
    let mut v = d.buf;
    v.resize(4096, 0);
    let p = v.as_ptr();
    let d = done(eq.read_at(&f, v, 0).unwrap());
    assert_eq!(d.result.unwrap(), expect.len());
    assert_eq!(d.buf.as_ptr(), p);
    assert_eq!(d.buf.len(), 4096);
    assert_eq!(d.buf[..expect.len()], expect[..]);
    eq.close(T5).unwrap();
}

#[test]
fn completion_orders() {
    const THREADS: usize = 8;
    const OPS: usize = 10_000;
    const BATCH: usize = 16;
    const SIZE: usize = 32;
    for mode in MODES {
        for order in [
            CompletionOrder::Fifo,
            CompletionOrder::Lifo,
            CompletionOrder::Random(0x5eed),
        ] {
            let mem = Arc::new(MemDfs::new());
            mem.complete_order(order);
            let dfs = Dfs::connect_mock(mem.clone()).unwrap();
            let f = Arc::new(dfs.create("/f").unwrap());
            let eq = queue(&mem, mode);
            let threads: Vec<_> = (0..THREADS)
                .map(|t| {
                    let (eq, f) = (eq.clone(), f.clone());
                    std::thread::spawn(move || {
                        let per = OPS / THREADS;
                        let mut i = 0;
                        while i < per {
                            let n = BATCH.min(per - i);
                            let slots: Vec<usize> = (i..i + n).map(|k| t * per + k).collect();
                            // Writes of each slot's own bytes, waited for in
                            // reverse order.
                            let writes: Vec<_> = slots
                                .iter()
                                .map(|s| {
                                    let data = pattern(SIZE, *s as u8);
                                    eq.write_at(&f, data, (s * SIZE) as u64).unwrap()
                                })
                                .collect();
                            for (w, s) in writes.into_iter().rev().zip(slots.iter().rev()) {
                                let d = done(w);
                                d.result.unwrap();
                                assert_eq!(d.buf, pattern(SIZE, *s as u8));
                            }
                            let reads: Vec<_> = slots
                                .iter()
                                .map(|s| {
                                    eq.read_at(&f, vec![0u8; SIZE], (s * SIZE) as u64).unwrap()
                                })
                                .collect();
                            for (r, s) in reads.into_iter().zip(&slots) {
                                let d = done(r);
                                assert_eq!(d.result.unwrap(), SIZE);
                                assert_eq!(d.buf, pattern(SIZE, *s as u8));
                            }
                            i += n;
                        }
                    })
                })
                .collect();
            for t in threads {
                t.join().unwrap();
            }
            assert_eq!(eq.in_flight(), 0);
            assert_eq!(mem.queued_events(), (0, 0));
            let st = eq.stats();
            assert_eq!(st.submitted, (2 * OPS) as u64);
            assert_eq!(st.submitted, st.completed);
            eq.close(T5).unwrap();
        }
    }
}

#[test]
fn array_round_trip_through_a_queue() {
    use daos::cont::{Container, ContainerOptions};
    use daos::obj::{ClassHints, ObjectClass, ObjectType, OpenMode};

    for mode in MODES {
        let mem = Arc::new(MemDfs::new());
        let c = Container::open_mock(mem.clone(), &ContainerOptions::new("p", "c")).unwrap();
        let oid = |ty| {
            c.oid_allocator()
                .next(ty, ObjectClass::S1, ClassHints::default())
                .unwrap()
        };
        let byte = c
            .array_open_with_attr(oid(ObjectType::ArrayByte), OpenMode::ReadWrite, 1, 1 << 20)
            .unwrap();
        let cells = c.array_create(oid(ObjectType::Array), 8, 1 << 20).unwrap();
        let eq = queue(&mem, mode);
        let data = pattern(10_000, 5);
        done(eq.array_write_at(&byte, 3, data.clone()).unwrap())
            .result
            .unwrap();
        let d = done(eq.array_read_at(&byte, 0, vec![0u8; 10_010]).unwrap());
        let counts = d.result.unwrap().counts().unwrap();
        assert_eq!((counts.cells_read, counts.short_read_cells), (10_003, 7));
        assert_eq!(&d.buf[3..10_003], &data[..]);
        let mut twin = vec![0u8; 10_010];
        byte.read_at(None, 0, &mut twin).unwrap();
        assert_eq!(d.buf, twin);
        // An array of 8-byte cells: whole cells only, and no counters.
        let r = eq.array_write_at(&cells, 0, vec![1u8; 12]);
        assert!(matches!(r, Err(ref r) if r.buf.len() == 12));
        done(eq.array_write_at(&cells, 1, pattern(64, 6)).unwrap())
            .result
            .unwrap();
        let d = done(eq.array_read_at(&cells, 0, vec![0u8; 72]).unwrap());
        assert_eq!(d.result.unwrap().counts(), None);
        assert_eq!(&d.buf[8..], &pattern(64, 6)[..]);
        eq.close(T5).unwrap();
        drop((byte, cells));
        c.close(T5).unwrap();
        // Two reads through the queue and the blocking twin.
        assert_eq!(mem.stats().io.array_read.calls, 3);
    }
}

#[test]
fn kv_round_trip_through_a_queue() {
    use daos::cont::{Container, ContainerOptions};
    use daos::obj::{ClassHints, ObjectClass, ObjectType, OpenMode};
    use daos::Error;

    for mode in MODES {
        let mem = Arc::new(MemDfs::new());
        let c = Container::open_mock(mem.clone(), &ContainerOptions::new("p", "c")).unwrap();
        let oid = c
            .oid_allocator()
            .next(ObjectType::KvHashed, ObjectClass::S1, ClassHints::default())
            .unwrap();
        let kv = c.kv(oid, OpenMode::ReadWrite).unwrap();
        let eq = queue(&mem, mode);
        let value = pattern(300, 9);
        let d = done(eq.kv_put(&kv, "key", value.clone()).unwrap());
        d.result.unwrap();
        assert_eq!(d.buf, value);
        let d = done(eq.kv_get(&kv, "key", vec![0u8; 512]).unwrap());
        assert_eq!(d.result.unwrap(), Some(300));
        assert_eq!(&d.buf[..300], &value[..]);
        assert_eq!(kv.get(None, "key").unwrap(), Some(value.clone()));
        // A destination that is too small comes back with the error.
        let d = done(eq.kv_get(&kv, "key", vec![0u8; 10]).unwrap());
        assert!(matches!(
            d.result,
            Err(Error::BufferTooSmall { needed: 300, .. })
        ));
        assert_eq!(d.buf.len(), 10);
        // An empty destination asks for the size.
        let d = done(eq.kv_get(&kv, "key", Vec::new()).unwrap());
        assert!(matches!(
            d.result,
            Err(Error::BufferTooSmall { needed: 300, .. })
        ));
        done(eq.kv_remove(&kv, "key").unwrap()).result.unwrap();
        assert_eq!(
            done(eq.kv_get(&kv, "key", vec![0u8; 8]).unwrap())
                .result
                .unwrap(),
            None
        );
        assert_eq!(kv.get(None, "key").unwrap(), None);
        eq.close(T5).unwrap();
        drop(kv);
        c.close(T5).unwrap();
    }
}

/// The commit of the backend stores the object as the transaction has it: a
/// put of another key that a queue made in between is gone (DAOS keeps it).
#[test]
fn commit_of_the_backend_replaces_the_whole_object() {
    use daos::cont::{Container, ContainerOptions};
    use daos::obj::{ClassHints, ObjectClass, ObjectType, OpenMode};
    use daos::tx::TxMode;

    let mem = Arc::new(MemDfs::new());
    let c = Container::open_mock(mem.clone(), &ContainerOptions::new("p", "c")).unwrap();
    let oid = c
        .oid_allocator()
        .next(ObjectType::KvHashed, ObjectClass::S1, ClassHints::default())
        .unwrap();
    let kv = c.kv(oid, OpenMode::ReadWrite).unwrap();
    let eq = queue(&mem, Reaper::Thread);
    let mut tx = c.tx(TxMode::ReadWrite).unwrap();
    kv.put(Some(&tx), "a", b"1").unwrap();
    done(eq.kv_put(&kv, "b", b"2".to_vec()).unwrap())
        .result
        .unwrap();
    assert_eq!(kv.get(None, "b").unwrap().as_deref(), Some(&b"2"[..]));
    tx.commit().unwrap();
    tx.close().unwrap();
    assert_eq!(kv.get(None, "a").unwrap().as_deref(), Some(&b"1"[..]));
    assert_eq!(kv.get(None, "b").unwrap(), None);
    eq.close(T5).unwrap();
}

#[test]
fn single_value_round_trip_through_a_queue() {
    use daos::cont::{Container, ContainerOptions};
    use daos::obj::{u64_key, ClassHints, ObjectClass, ObjectType, OpenMode};
    use daos::Error;

    for mode in MODES {
        let mem = Arc::new(MemDfs::new());
        let c = Container::open_mock(mem.clone(), &ContainerOptions::new("p", "c")).unwrap();
        let eq = queue(&mem, mode);
        for ty in [ObjectType::MultiHashed, ObjectType::DkeyUint64] {
            let oid = c
                .oid_allocator()
                .next(ty, ObjectClass::S1, ClassHints::default())
                .unwrap();
            let o = c.object(oid, OpenMode::ReadWrite).unwrap();
            let dkey = if ty.dkey_is_u64() {
                u64_key(3).to_vec()
            } else {
                b"dkey".to_vec()
            };
            let value = pattern(300, 9);
            let d = done(eq.update_single(&o, &dkey, b"akey", value.clone()).unwrap());
            d.result.unwrap();
            assert_eq!(d.buf, value);
            let d = done(eq.fetch_single(&o, &dkey, b"akey", vec![0u8; 512]).unwrap());
            assert_eq!(d.result.unwrap(), Some(300));
            assert_eq!(&d.buf[..300], &value[..]);
            assert_eq!(
                o.get_single_vec(None, &dkey, b"akey").unwrap(),
                Some(value.clone())
            );
            // A destination that is too small comes back with the error.
            let d = done(eq.fetch_single(&o, &dkey, b"akey", vec![0u8; 10]).unwrap());
            assert!(matches!(
                d.result,
                Err(Error::BufferTooSmall { needed: 300, .. })
            ));
            assert_eq!(d.buf.len(), 10);
            // An empty destination asks for the size: of a present value
            // and of a missing one.
            let d = done(eq.fetch_single(&o, &dkey, b"akey", Vec::new()).unwrap());
            assert!(matches!(
                d.result,
                Err(Error::BufferTooSmall { needed: 300, .. })
            ));
            let d = done(eq.fetch_single(&o, &dkey, b"missing", Vec::new()).unwrap());
            assert_eq!(d.result.unwrap(), None);
            let d = done(
                eq.fetch_single(&o, &dkey, b"missing", vec![0u8; 8])
                    .unwrap(),
            );
            assert_eq!(d.result.unwrap(), None);
            // A dkey of the wrong length on an object with integer dkeys.
            if ty.dkey_is_u64() {
                let r = eq.update_single(&o, b"seven77", b"akey", vec![1u8; 2]);
                assert!(matches!(r, Err(ref r) if matches!(r.error, Error::InvalidArgument(_))));
            }
            drop(o);
        }
        eq.close(T5).unwrap();
        c.close(T5).unwrap();
    }
}
