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

#[test]
fn latency_is_applied_per_function() {
    use std::time::Duration;
    let mem = Arc::new(MemDfs::new());
    let dfs = crate::Dfs::connect_mock(mem.clone()).unwrap();
    let f = dfs.create("/f").unwrap();
    f.write_all_at(b"0123456789", 0).unwrap();
    let delay = Duration::from_millis(30);
    mem.latency("dfs_read", delay);
    let mut buf = [0u8; 4];
    for _ in 0..3 {
        f.read_at(&mut buf, 0).unwrap();
    }
    f.write_all_at(b"x", 0).unwrap();
    assert_eq!(mem.sleeps(), vec![("dfs_read".to_string(), delay); 3]);
    mem.latency("dfs_read", Duration::ZERO);
    f.read_at(&mut buf, 0).unwrap();
    assert_eq!(mem.sleeps().len(), 3);
}

#[test]
fn capacity_usage_matches_the_tree() {
    use crate::{ConnectOptions, Consistency, Dfs};
    let mem = Arc::new(MemDfs::new());
    let options = ConnectOptions::new("mock", "mock").consistency(Consistency::Balanced);
    let dfs = Dfs::connect_mock_with(mem.clone(), &options).unwrap();
    // The running count must equal a count made from the tree.
    let usage = || {
        let (running, counted) = mem.usage();
        assert_eq!(running, counted);
        running
    };
    assert_eq!(usage(), 0);
    let a = dfs.create("/a").unwrap();
    a.write_all_at(&[1u8; 100], 0).unwrap();
    assert_eq!(usage(), 100);
    // An overwrite inside the file, then one that extends it.
    a.write_all_at(&[2u8; 50], 10).unwrap();
    assert_eq!(usage(), 100);
    a.write_all_at(&[3u8; 50], 80).unwrap();
    assert_eq!(usage(), 130);
    a.set_len(200).unwrap();
    assert_eq!(usage(), 200);
    a.set_len(60).unwrap();
    assert_eq!(usage(), 60);
    dfs.write("/b", &[4u8; 40]).unwrap();
    assert_eq!(usage(), 100);
    // A move over a file gives the bytes of the replaced one back.
    dfs.rename("/b", "/a").unwrap();
    assert_eq!(usage(), 40);
    // Removal with a handle still open: the bytes come back at once.
    let b = dfs.open("/a").unwrap();
    dfs.remove_file("/a").unwrap();
    assert_eq!(usage(), 0);
    drop(a);
    // What is written through the handle afterwards is counted, until the
    // last handle is closed.
    let w = dfs
        .open_with("/c", crate::OpenOptions::new().write(true).create(true))
        .unwrap();
    w.write_all_at(&[5u8; 30], 0).unwrap();
    dfs.remove_file("/c").unwrap();
    assert_eq!(usage(), 0);
    w.write_all_at(&[6u8; 25], 0).unwrap();
    assert_eq!(usage(), 25);
    drop(w);
    drop(b);
    assert_eq!(usage(), 0);
    // A move that fails after its destination was emptied is undone, and
    // the count with it.
    dfs.write("/src", &[7u8; 10]).unwrap();
    dfs.write("/dst", &[8u8; 70]).unwrap();
    assert_eq!(usage(), 80);
    mem.fail_move_after("remove");
    assert!(dfs.rename("/src", "/dst").is_err());
    assert_eq!(usage(), 80);
    assert_eq!(dfs.read("/dst").unwrap(), [8u8; 70]);
    mem.fail_move_after("insert");
    assert!(dfs.rename("/src", "/dst").is_err());
    assert_eq!(usage(), 80);
    dfs.rename("/src", "/dst").unwrap();
    assert_eq!(usage(), 10);
}

const DER_IO: i32 = -2001;

/// An open handle of the file `path`, made below the public API.
fn raw_file(mem: &MemDfs, dfs: &crate::Dfs, path: &str) -> *mut sys::dfs_obj_t {
    let c = std::ffi::CString::new(path).unwrap();
    let mut obj = std::ptr::null_mut();
    // SAFETY: a live mount of this backend; a NUL-terminated path and an
    // out-pointer to a local.
    let rc = unsafe {
        mem.dfs_lookup(
            dfs.mount.cookie() as *mut sys::dfs_t,
            c.as_ptr(),
            libc::O_RDWR,
            &mut obj,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        )
    };
    assert_eq!(rc, 0);
    obj
}

fn byte_array(c: &Container, ty: ObjectType, cell: u64) -> crate::array::Array {
    let oid = c
        .oid_allocator()
        .next(ty, ObjectClass::S1, ClassHints::default())
        .unwrap();
    match ty {
        ObjectType::Array => c.array_create(oid, cell, 64).unwrap(),
        _ => c
            .array_open_with_attr(oid, OpenMode::ReadWrite, cell, 64)
            .unwrap(),
    }
}

#[test]
fn partial_read_leaves_the_output_count() {
    let mem = Arc::new(MemDfs::new());
    let dfs = crate::Dfs::connect_mock(mem.clone()).unwrap();
    dfs.write("/f", b"0123456789").unwrap();
    let obj = raw_file(&mem, &dfs, "/f");
    let mut dst = [0xEEu8; 8];
    let mut iov = d_iov_t {
        iov_buf: dst.as_mut_ptr().cast(),
        iov_buf_len: dst.len(),
        iov_len: dst.len(),
    };
    let mut sgl = sys::d_sg_list_t {
        sg_nr: 1,
        sg_nr_out: 0,
        sg_iovs: &mut iov,
    };
    let mut read_size = MARK;
    mem.fail_after_partial("dfs_read", 3, libc::EIO);
    // SAFETY: a live mount and file handle; one iov over `dst`; an
    // out-pointer to a local; the handle is released once.
    let rc = unsafe {
        let rc = mem.dfs_read(
            dfs.mount.cookie() as *mut sys::dfs_t,
            obj,
            &mut sgl,
            0,
            &mut read_size,
            std::ptr::null_mut(),
        );
        assert_eq!(mem.dfs_release(obj), 0);
        rc
    };
    assert_eq!(rc, libc::EIO);
    assert_eq!(read_size, MARK);
    assert_eq!(&dst, b"012\xEE\xEE\xEE\xEE\xEE");

    let c = container(&mem);
    let a = byte_array(&c, ObjectType::ArrayByte, 1);
    a.write_at(None, 0, b"abcdefgh").unwrap();
    let mut dst = [0xEEu8; 8];
    let mut iov = d_iov_t {
        iov_buf: dst.as_mut_ptr().cast(),
        iov_buf_len: dst.len(),
        iov_len: dst.len(),
    };
    let mut sgl = sys::d_sg_list_t {
        sg_nr: 1,
        sg_nr_out: 0,
        sg_iovs: &mut iov,
    };
    let mut range = sys::daos_range_t {
        rg_idx: 0,
        rg_len: 8,
    };
    let mut iod = sys::daos_array_iod_t {
        arr_nr: 1,
        arr_rgs: &mut range,
        arr_nr_short_read: MARK,
        arr_nr_read: MARK,
    };
    mem.fail_after_partial("daos_array_read", 3, DER_IO);
    // SAFETY: a live array handle; descriptors over locals; ev NULL.
    let rc = unsafe {
        mem.daos_array_read(
            daos_handle_t { cookie: a.as_raw() },
            sys::DAOS_TX_NONE,
            &mut iod,
            &mut sgl,
            std::ptr::null_mut(),
        )
    };
    assert_eq!(rc, DER_IO);
    assert_eq!((iod.arr_nr_read, iod.arr_nr_short_read), (MARK, MARK));
    assert_eq!(&dst, b"abc\xEE\xEE\xEE\xEE\xEE");
}

#[test]
fn partial_read_copies_what_a_read_would_fill() {
    let mem = Arc::new(MemDfs::new());
    let dfs = crate::Dfs::connect_mock(mem.clone()).unwrap();
    // One byte is left behind the offset.
    let f = dfs.create("/f").unwrap();
    f.write_all_at(b"0123456789", 0).unwrap();
    let before = mem.bytes_read();
    let mut dst = [0xEEu8; 8];
    mem.fail_after_partial("dfs_read", 3, libc::EIO);
    assert!(f.read_at(&mut dst, 9).is_err());
    assert_eq!(&dst, b"9\xEE\xEE\xEE\xEE\xEE\xEE\xEE");
    assert_eq!(mem.bytes_read(), before + 1);

    // An array of 8 cells with a hole in cells 1 and 2.
    let c = container(&mem);
    for (ty, want) in [
        // A byte array reads a hole below its size as zeros.
        (ObjectType::ArrayByte, *b"a\0\0\xEE"),
        // Another array leaves the buffer as it was.
        (ObjectType::Array, *b"a\xEE\xEE\xEE"),
    ] {
        let a = byte_array(&c, ty, 1);
        a.write_at(None, 0, b"a").unwrap();
        a.write_at(None, 3, b"defgh").unwrap();
        let before = mem.bytes_read();
        let mut dst = [0xEEu8; 4];
        mem.fail_after_partial("daos_array_read", 3, DER_IO);
        assert!(a.read_at(None, 0, &mut dst).is_err());
        assert_eq!(dst, want, "{ty:?}");
        let copied = want.iter().filter(|b| **b != 0xEE).count() as u64;
        assert_eq!(mem.bytes_read(), before + copied, "{ty:?}");
        // The fault is spent.
        a.read_at(None, 0, &mut dst).unwrap();
    }
}

#[test]
fn partial_write_and_capacity() {
    let mem = Arc::new(MemDfs::new());
    let dfs = crate::Dfs::connect_mock(mem.clone()).unwrap();
    let f = dfs.create("/f").unwrap();
    // Three bytes of room.
    mem.capacity(Some(3));
    mem.fail_after_partial("dfs_write", 3, libc::EIO);
    let e = f.write_all_at(b"ABCDEFGH", 0).unwrap_err();
    assert_eq!(e.raw_os_error(), Some(libc::EIO));
    assert_eq!(dfs.read("/f").unwrap(), b"ABC");
    assert_eq!(mem.usage(), (3, 3));
    // The fault is spent: an overwrite inside the size works.
    f.write_all_at(b"xyz", 0).unwrap();
    // Four bytes do not fit: nothing is stored, and the error is the one of
    // the capacity.
    f.set_len(0).unwrap();
    mem.fail_after_partial("dfs_write", 4, libc::EIO);
    let e = f.write_all_at(b"ABCDEFGH", 0).unwrap_err();
    assert_eq!(e.raw_os_error(), Some(libc::ENOSPC));
    assert_eq!(f.size().unwrap(), 0);
    assert_eq!(mem.usage(), (0, 0));
    f.write_all_at(b"abc", 0).unwrap();
    assert_eq!(dfs.read("/f").unwrap(), b"abc");
}

#[test]
fn partial_array_write_inside_a_cell() {
    let mem = Arc::new(MemDfs::new());
    let c = container(&mem);
    let a = byte_array(&c, ObjectType::Array, 4);
    let before = mem.bytes_written();
    // Two cells are asked for; three bytes arrive.
    mem.fail_after_partial("daos_array_write", 3, DER_IO);
    assert!(a.write_at(None, 0, b"abcdefgh").is_err());
    assert_eq!(mem.bytes_written(), before + 3);
    assert_eq!(a.size(None).unwrap(), 1);
    let mut cell = [0xEEu8; 4];
    a.read_at(None, 0, &mut cell).unwrap();
    assert_eq!(&cell, b"abc\0");
    // On a cell that exists the other bytes stay.
    a.write_at(None, 0, b"wxyzWXYZ").unwrap();
    mem.fail_after_partial("daos_array_write", 3, DER_IO);
    assert!(a.write_at(None, 0, b"abcdefgh").is_err());
    assert_eq!(a.size(None).unwrap(), 2);
    let mut cells = [0u8; 8];
    a.read_at(None, 0, &mut cells).unwrap();
    assert_eq!(&cells, b"abczWXYZ");
}

const DER_KEY2BIG: i32 = -2012;

/// `n` dkeys `key-0..` on a new object of `class`, and ten akeys on the first.
fn listed_object(c: &Container, class: ObjectClass, n: usize) -> Object {
    let oid = c
        .oid_allocator()
        .next(ObjectType::MultiHashed, class, ClassHints::default())
        .unwrap();
    let o = c.object(oid, OpenMode::ReadWrite).unwrap();
    for i in 0..n {
        o.put_single(None, format!("key-{i}").as_bytes(), b"a", b"v")
            .unwrap();
    }
    for i in 0..10 {
        o.put_single(None, b"key-0", format!("a{i}").as_bytes(), b"v")
            .unwrap();
    }
    o
}

/// One raw list call for up to `nr` keys in `bytes` bytes: the result, and
/// the number of keys or, for a key that does not fit, its length.
fn list(
    mem: &MemDfs,
    o: &Object,
    th: daos_handle_t,
    dkey: Option<&[u8]>,
    anchor: &mut sys::daos_anchor_t,
    nr: u32,
    bytes: usize,
) -> (i32, u64) {
    let mut got = nr;
    let mut kds = vec![sys::daos_key_desc_t::default(); nr as usize];
    let mut buf = vec![0u8; bytes];
    let mut iov = d_iov_t {
        iov_buf: buf.as_mut_ptr().cast(),
        iov_buf_len: bytes,
        iov_len: bytes,
    };
    let mut sgl = sys::d_sg_list_t {
        sg_nr: 1,
        sg_nr_out: 0,
        sg_iovs: &mut iov,
    };
    let oh = daos_handle_t { cookie: o.as_raw() };
    let ev = std::ptr::null_mut();
    // SAFETY: a live object handle; every pointer is to a local that
    // outlives the call (the dkey is only read); ev NULL.
    let rc = unsafe {
        match dkey {
            None => {
                mem.daos_obj_list_dkey(oh, th, &mut got, kds.as_mut_ptr(), &mut sgl, anchor, ev)
            }
            Some(k) => {
                let mut d = d_iov_t {
                    iov_buf: k.as_ptr() as *mut _,
                    iov_buf_len: k.len(),
                    iov_len: k.len(),
                };
                mem.daos_obj_list_akey(
                    oh,
                    th,
                    &mut d,
                    &mut got,
                    kds.as_mut_ptr(),
                    &mut sgl,
                    anchor,
                    ev,
                )
            }
        }
    };
    let n = if rc == 0 {
        u64::from(got)
    } else {
        kds[0].kd_key_len
    };
    (rc, n)
}

#[test]
fn listing_memory_is_kept_until_the_end_or_the_end_of_a_group() {
    const NONE: daos_handle_t = sys::DAOS_TX_NONE;
    let mem = Arc::new(MemDfs::new());
    let c = container(&mem);
    let plain = listed_object(&c, ObjectClass::S1, 10);
    let ec = listed_object(&c, ObjectClass::EC_2P1G1, 10);
    let new = sys::daos_anchor_t::new;

    let (mut a, mut b) = (new(), new());
    for (keys, attached) in [(4, 1), (4, 1), (2, 0)] {
        assert_eq!(list(&mem, &plain, NONE, None, &mut a, 4, 64), (0, keys));
        assert_eq!(a.da_sub_anchors, 0);
        assert_eq!(list(&mem, &ec, NONE, None, &mut b, 4, 64), (0, keys));
        assert_eq!(b.da_sub_anchors != 0, attached == 1);
        assert_eq!(mem.attached_listings(), attached);
    }
    assert!(a.is_eof() && b.is_eof());

    // The five bytes of a key fill the buffer exactly: too small with
    // memory attached, and the memory stays.
    let (mut a, mut b) = (new(), new());
    assert_eq!(list(&mem, &plain, NONE, None, &mut a, 4, 5), (0, 1));
    assert_eq!(list(&mem, &ec, NONE, None, &mut b, 4, 5), (DER_KEY2BIG, 5));
    assert_eq!(mem.attached_listings(), 1);
    assert_eq!(list(&mem, &ec, NONE, None, &mut b, 4, 10), (0, 1));
    mem.fail_next("daos_obj_list_dkey", DER_IO);
    assert_eq!(list(&mem, &ec, NONE, None, &mut b, 4, 64).0, DER_IO);
    assert_eq!(mem.attached_listings(), 1);
    // Groups of five keys: a page ends with its group, which frees the
    // memory, and the next page attaches again.
    mem.set_ec_group_keys(Some(5));
    assert_eq!(list(&mem, &ec, NONE, None, &mut b, 100, 640), (0, 4));
    assert_eq!((mem.attached_listings(), b.is_eof()), (0, false));
    assert_eq!(list(&mem, &ec, NONE, None, &mut b, 4, 64), (0, 4));
    assert_eq!(mem.attached_listings(), 1);
    assert_eq!(list(&mem, &ec, NONE, None, &mut b, 4, 64), (0, 1));
    assert_eq!((mem.attached_listings(), b.is_eof()), (0, true));
    mem.set_ec_group_keys(None);

    // The first call attaches and fails; the listing can go on.
    mem.fail_first_list_attached(DER_IO);
    let mut b = new();
    assert_eq!(list(&mem, &ec, NONE, None, &mut b, 100, 640).0, DER_IO);
    assert_eq!(mem.attached_listings(), 1);
    assert_eq!(list(&mem, &ec, NONE, None, &mut b, 100, 640), (0, 10));
    assert_eq!(mem.attached_listings(), 0);

    // Akeys attach only when asked to.
    for on in [false, true] {
        mem.set_ec_akey_listing_attaches(on);
        let mut b = new();
        let dkey = Some(&b"key-0"[..]);
        assert_eq!(list(&mem, &ec, NONE, dkey, &mut b, 4, 64), (0, 4));
        assert_eq!(mem.attached_listings(), usize::from(on));
        assert_eq!(list(&mem, &ec, NONE, dkey, &mut b, 100, 640), (0, 7));
        assert_eq!(mem.attached_listings(), 0);
    }

    // Calls with a transaction handle are counted.
    assert_eq!(mem.list_calls_in_transaction(), 0);
    let tx = c.tx(crate::tx::TxMode::ReadOnly).unwrap();
    let th = crate::tx::th(Some(&tx), &c.conn, false).unwrap();
    assert_eq!(list(&mem, &ec, th, None, &mut new(), 100, 640), (0, 10));
    assert_eq!(mem.list_calls_in_transaction(), 1);
    tx.close().unwrap();
}

#[test]
fn directory_listing_lists_again_until_the_batch_is_full() {
    let mem = Arc::new(MemDfs::new());
    let dfs = crate::Dfs::connect_mock(mem.clone()).unwrap();
    let raw = dfs.mount.cookie() as *mut sys::dfs_t;
    for (name, class) in [(c"plain", ObjectClass::S1), (c"ec", ObjectClass::EC_2P1G1)] {
        // SAFETY: a live mount of this backend; NUL-terminated name; NULL
        // names the root directory.
        let rc =
            unsafe { mem.dfs_mkdir(raw, std::ptr::null_mut(), name.as_ptr(), 0o755, class.id()) };
        assert_eq!(rc, 0);
        for i in 0..10 {
            let path = format!("/{}/f{i}", name.to_str().unwrap());
            dfs.write(&path, b"x").unwrap();
        }
    }
    let (plain, ec) = (raw_file(&mem, &dfs, "/plain"), raw_file(&mem, &dfs, "/ec"));
    // Names of two bytes, listed without a callback.
    let iterate = |dir, anchor: &mut sys::daos_anchor_t, nr: u32, bytes| {
        let mut nr = nr;
        // SAFETY: a live mount and directory handle; the other pointers are
        // to locals; no callback.
        let rc = unsafe {
            mem.dfs_iterate(raw, dir, anchor, &mut nr, bytes, None, std::ptr::null_mut())
        };
        (rc, nr)
    };
    let new = sys::daos_anchor_t::new;
    let mut a = new();
    assert_eq!(iterate(plain, &mut a, 3, 6), (0, 3));
    assert_eq!((a.da_sub_anchors, mem.attached_listings()), (0, 0));
    assert_eq!(iterate(plain, &mut a, 100, 100), (0, 7));
    assert!(a.is_eof());
    // The last of three names ends at the end of the buffer. It is listed
    // again into the two bytes that are left, and does not fit.
    let mut a = new();
    assert_eq!(iterate(ec, &mut a, 3, 6).0, libc::E2BIG);
    assert_eq!(mem.attached_listings(), 1);
    assert_eq!(iterate(ec, &mut a, 3, 7), (0, 3));
    assert_eq!(mem.attached_listings(), 1);
    // The end of a group inside the call does not end the call.
    mem.set_ec_group_keys(Some(6));
    assert_eq!(iterate(ec, &mut a, 3, 100), (0, 3));
    assert_eq!(mem.attached_listings(), 1);
    assert_eq!(iterate(ec, &mut a, 100, 100), (0, 2));
    assert!(a.is_eof());
    assert_eq!(mem.attached_listings(), 0);
    let mut a = new();
    assert_eq!(iterate(ec, &mut a, 6, 100), (0, 6));
    assert_eq!((mem.attached_listings(), a.is_eof()), (0, false));
    mem.set_ec_group_keys(None);
    // A name that comes twice counts twice, for the number and for the bytes.
    mem.list_names_twice(true);
    let mut a = new();
    assert_eq!(iterate(plain, &mut a, 1, 100).0, libc::EINVAL);
    assert_eq!(iterate(plain, &mut a, 2, 3).0, libc::E2BIG);
    assert_eq!(iterate(plain, &mut a, 2, 4), (0, 2));
    assert_eq!(iterate(plain, &mut a, 5, 100), (0, 4));
    assert_eq!(iterate(plain, &mut a, 4, 12), (0, 4));
    assert_eq!(iterate(plain, &mut a, 100, 12), (0, 6));
    assert_eq!(iterate(plain, &mut a, 100, 100), (0, 4));
    assert!(a.is_eof());
    let mut a = new();
    assert_eq!(iterate(ec, &mut a, 2, 4).0, libc::E2BIG);
    assert_eq!(iterate(ec, &mut a, 2, 5), (0, 2));
    assert_eq!(iterate(ec, &mut a, 100, 100), (0, 18));
    assert_eq!(mem.attached_listings(), 0);
    mem.list_names_twice(false);
    // The first call attaches and fails.
    mem.fail_first_list_attached(libc::EIO);
    let mut a = new();
    assert_eq!(iterate(ec, &mut a, 6, 100).0, libc::EIO);
    assert_eq!(mem.attached_listings(), 1);
    assert_eq!(iterate(ec, &mut a, 100, 100), (0, 10));
    assert_eq!(mem.attached_listings(), 0);
    // dfs_readdirplus fails after it has listed: three names are passed over.
    mem.fail_first_list_attached(libc::EIO);
    let mut a = new();
    let mut nr = 3;
    let mut dirs = [sys::zeroed_dirent(); 3];
    let mut stats = [sys::zeroed_stat(); 3];
    // SAFETY: a live mount and directory handle; both arrays hold `nr`
    // elements.
    let rc = unsafe {
        crate::sys::api::opt::dfs_readdirplus(
            mem.as_ref(),
            raw,
            ec,
            &mut a,
            &mut nr,
            dirs.as_mut_ptr(),
            stats.as_mut_ptr(),
        )
    };
    assert_eq!(rc.unwrap(), libc::EIO);
    assert_eq!(mem.attached_listings(), 1);
    assert_eq!(iterate(ec, &mut a, 100, 100), (0, 7));
    assert_eq!(mem.attached_listings(), 0);
    for dir in [plain, ec] {
        // SAFETY: released once.
        assert_eq!(unsafe { mem.dfs_release(dir) }, 0);
    }
}
