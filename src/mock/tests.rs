// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0

//! Unit tests of the in-memory backend that call it below the public API.

use std::sync::Arc;

use super::MemDfs;
use crate::cont::{Container, ContainerOptions};
use crate::obj::{u64_key, ClassHints, Object, ObjectClass, ObjectType, OpenMode};
use crate::sys::api::Raw;
use crate::sys::{self, d_iov_t, daos_handle_t, daos_recx_t};

const DER_INVAL: i32 = -1003;
/// What key storage holds before a raw call.
const MARK: u64 = 0xA5A5_5A5A_A5A5_5A5A;

fn container(mem: &Arc<MemDfs>) -> Container {
    Container::open_mock(mem.clone(), &ContainerOptions::new("pool", "c")).unwrap()
}

fn object(c: &Container, ty: ObjectType) -> Object {
    let oid = c
        .oid_allocator()
        .next(ty, ObjectClass::S1, ClassHints::default())
        .unwrap();
    c.object(oid, OpenMode::ReadWrite).unwrap()
}

/// A key of a raw query.
enum Key<'a> {
    /// Looked for: storage for an integer key, preset to [`MARK`].
    Find,
    /// A given integer key.
    Int(u64),
    /// A given byte key.
    Bytes(&'a [u8]),
}

/// What a raw `daos_obj_query_key` left behind.
#[derive(Debug, PartialEq, Eq)]
struct Out {
    rc: i32,
    /// Length and integer storage of the dkey after the call.
    dkey: (usize, u64),
    /// Integer storage of the akey after the call ([`MARK`] for a byte
    /// akey).
    akey: u64,
    recx: (u64, u64),
}

fn query(mem: &MemDfs, o: &Object, flags: u64, dkey: Key<'_>, akey: Key<'_>) -> Out {
    fn iov(key: &Key<'_>, storage: &mut u64) -> d_iov_t {
        match key {
            Key::Find => iov_of(storage),
            Key::Int(v) => {
                *storage = *v;
                iov_of(storage)
            }
            Key::Bytes(b) => d_iov_t {
                iov_buf: b.as_ptr() as *mut _,
                iov_buf_len: b.len(),
                iov_len: b.len(),
            },
        }
    }
    fn iov_of(storage: &mut u64) -> d_iov_t {
        d_iov_t {
            iov_buf: (storage as *mut u64).cast(),
            iov_buf_len: 8,
            iov_len: 8,
        }
    }
    let (mut d, mut a) = (MARK, MARK);
    let mut dkey = iov(&dkey, &mut d);
    let mut akey = iov(&akey, &mut a);
    let mut recx = daos_recx_t {
        rx_idx: MARK,
        rx_nr: MARK,
    };
    // SAFETY: a live object handle; iovs to locals that outlive the call
    // (byte keys are only read); ev NULL.
    let rc = unsafe {
        mem.daos_obj_query_key(
            daos_handle_t { cookie: o.as_raw() },
            sys::DAOS_TX_NONE,
            flags,
            &mut dkey,
            &mut akey,
            &mut recx,
            std::ptr::null_mut(),
        )
    };
    Out {
        rc,
        dkey: (dkey.iov_len, d),
        akey: a,
        recx: (recx.rx_idx, recx.rx_nr),
    }
}

const MAX: u64 = sys::DAOS_GET_MAX;
const DKEY: u64 = sys::DAOS_GET_DKEY;
const AKEY: u64 = sys::DAOS_GET_AKEY;
const RECX: u64 = sys::DAOS_GET_RECX;

#[test]
fn find_passes_over_dkeys_without_the_akey() {
    let mem = Arc::new(MemDfs::new());
    let c = container(&mem);
    let byte_akey = [0x00, 0x01, b'a'];

    // Dkey 5 and 7 hold records under the byte akey, dkey 9 another akey.
    let o = object(&c, ObjectType::DkeyUint64);
    o.write_records(None, &u64_key(5), &byte_akey, 1, 10, b"abcd")
        .unwrap();
    o.write_records(None, &u64_key(7), &byte_akey, 1, 3, b"ab")
        .unwrap();
    o.write_records(None, &u64_key(7), &byte_akey, 1, 40, b"abcdef")
        .unwrap();
    o.put_single(None, &u64_key(9), b"other", b"v").unwrap();
    let out = query(
        &mem,
        &o,
        MAX | DKEY | RECX,
        Key::Find,
        Key::Bytes(&byte_akey),
    );
    assert_eq!((out.rc, out.dkey, out.recx), (0, (8, 7), (40, 6)));
    // A given dkey is only read.
    let out = query(&mem, &o, MAX | RECX, Key::Int(7), Key::Bytes(&byte_akey));
    assert_eq!((out.rc, out.dkey, out.recx), (0, (8, 7), (40, 6)));
    let out = query(&mem, &o, MAX | RECX, Key::Int(9), Key::Bytes(&byte_akey));
    assert_eq!((out.rc, out.dkey, out.recx), (0, (8, 9), (0, 0)));
    // The akey of this type is not an integer: refused, nothing written.
    let out = query(&mem, &o, MAX | DKEY | AKEY, Key::Find, Key::Find);
    assert_eq!(
        out,
        Out {
            rc: DER_INVAL,
            dkey: (8, MARK),
            akey: MARK,
            recx: (MARK, MARK)
        }
    );
    // Dkeys exist and none holds the akey that is asked for.
    let out = query(&mem, &o, MAX | DKEY | RECX, Key::Find, Key::Bytes(b"none"));
    assert_eq!((out.rc, out.dkey, out.recx), (0, (0, MARK), (0, 0)));

    // An object without dkeys, and one whose only dkey is 0.
    let empty = object(&c, ObjectType::DkeyUint64);
    let out = query(&mem, &empty, MAX | DKEY, Key::Find, Key::Bytes(b"a"));
    assert_eq!((out.rc, out.dkey), (0, (0, MARK)));
    let zero = object(&c, ObjectType::DkeyUint64);
    zero.write_records(None, &u64_key(0), b"a", 1, 4, b"ab")
        .unwrap();
    let out = query(&mem, &zero, MAX | DKEY, Key::Find, Key::Bytes(b"a"));
    assert_eq!((out.rc, out.dkey), (0, (8, 0)));

    // A given akey is looked at only with the extent.
    let m = object(&c, ObjectType::MultiUint64);
    for d in [5u64, 9] {
        m.put_single(None, &u64_key(d), &u64_key(3), b"v").unwrap();
    }
    m.write_records(None, &u64_key(7), &u64_key(4), 1, 2, b"ab")
        .unwrap();
    let out = query(&mem, &m, MAX | DKEY, Key::Find, Key::Int(4));
    assert_eq!((out.rc, out.dkey, out.akey), (0, (8, 9), 4));
    let out = query(&mem, &m, MAX | DKEY | RECX, Key::Find, Key::Int(4));
    assert_eq!((out.rc, out.dkey, out.recx), (0, (8, 7), (2, 2)));
    let out = query(&mem, &m, MAX | DKEY | RECX, Key::Find, Key::Int(77));
    assert_eq!((out.rc, out.dkey, out.recx), (0, (0, MARK), (0, 0)));
    // An akey that is looked for under a given dkey is not written back.
    let out = query(&mem, &m, MAX | AKEY, Key::Int(7), Key::Find);
    assert_eq!((out.rc, out.dkey, out.akey), (0, (8, 7), MARK));

    // Both keys and the extent are looked for: a dkey whose largest akey
    // holds a single value is passed over, also when another akey of it
    // has records.
    let both = object(&c, ObjectType::MultiUint64);
    for k in [1u64, 3, 5, 9] {
        both.put_single(None, &u64_key(k), &u64_key(k + 100), b"v")
            .unwrap();
        both.write_records(None, &u64_key(k), &u64_key(7), 1, k * 10, b"r")
            .unwrap();
    }
    let out = query(&mem, &both, MAX | DKEY | AKEY | RECX, Key::Find, Key::Find);
    assert_eq!(
        out,
        Out {
            rc: 0,
            dkey: (0, MARK),
            akey: MARK,
            recx: (0, 0)
        }
    );
    both.write_records(None, &u64_key(8), &u64_key(7), 1, 80, b"r")
        .unwrap();
    let out = query(&mem, &both, MAX | DKEY | AKEY | RECX, Key::Find, Key::Find);
    assert_eq!(
        out,
        Out {
            rc: 0,
            dkey: (8, 8),
            akey: 7,
            recx: (80, 1)
        }
    );
}
