// Copyright (c) 2026 Jihyeon Gim
// SPDX-License-Identifier: MIT OR Apache-2.0
// Portions transcribed from DAOS headers, BSD-2-Clause-Patent, see LICENSE-THIRD-PARTY

//! Object identifiers, types and classes.
//!
//! The upper 32 bits of `oid.hi` belong to DAOS (`daos_obj.h`): 8 bits of
//! object type, 8 bits of redundancy (the class "ord"), 16 bits of group
//! count. The decoding here transcribes the inline functions
//! `daos_obj_id2type`, `daos_obj_id2ord`, `daos_obj_id2class` and
//! `daos_obj_id2grp_nr`, whose results the ABI probe prints for test vectors.

use std::fmt;

use crate::cont::Container;
use crate::error::{Error, Result};
use crate::sys;
use crate::sys::api::Raw;

/// Bit shift of the object type in `oid.hi` (`OID_FMT_TYPE_SHIFT`).
const TYPE_SHIFT: u32 = 56;
/// Bit shift of the redundancy value (`OID_FMT_CLASS_SHIFT`).
const CLASS_SHIFT: u32 = 48;
/// Bit shift of the group count (`OID_FMT_META_SHIFT`).
const META_SHIFT: u32 = 32;
/// `OC_REDUN_SHIFT` (`daos_obj_class.h`).
const OC_REDUN_SHIFT: u32 = 24;
/// First redundancy value after the erasure-code range (`OC_BACK_COMPAT`).
const OC_BACK_COMPAT: u32 = 50;
/// `OC_RP_XSF` (`daos_obj_class.h`): one group whose number of replicas is
/// chosen from the pool when an object is made.
const OC_RP_XSF: u32 = 80;

/// How an object is placed, as far as its id tells: what a key query needs
/// to know about it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Placement {
    /// Without redundancy or replicated: the number of groups, and the
    /// number of all shards when the id shows it (`RP_XSF` does not).
    Plain {
        /// Redundancy groups.
        groups: u32,
        /// Shards of all groups.
        shards: Option<u32>,
    },
    /// An erasure-code class.
    ErasureCode,
    /// A redundancy value this crate does not know.
    Unknown,
}

/// A DAOS object identifier (`daos_obj_id_t`).
///
/// `lo` and the low 32 bits of `hi` belong to the application; the upper 32
/// bits of `hi` are written by
/// [`Container::generate_oid`](crate::Container::generate_oid). Displays as
/// `hi.lo`, the form DAOS tools print.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Default)]
pub struct ObjectId {
    /// Low 64 bits.
    pub lo: u64,
    /// High 64 bits (upper 32 bits: type, class, groups).
    pub hi: u64,
}

impl fmt::Debug for ObjectId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ObjectId({}.{})", self.hi, self.lo)
    }
}

impl fmt::Display for ObjectId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.hi, self.lo)
    }
}

impl ObjectId {
    /// From the two halves.
    pub const fn new(lo: u64, hi: u64) -> ObjectId {
        ObjectId { lo, hi }
    }

    /// The object type encoded in `hi`, or `None` for a value this crate
    /// does not name (for example the object ID tables of snapshots).
    pub fn object_type(self) -> Option<ObjectType> {
        ObjectType::from_raw((self.hi >> TYPE_SHIFT) as u32)
    }

    /// The redundancy value (`daos_obj_id2ord`).
    pub(crate) fn ord(self) -> u32 {
        ((self.hi >> CLASS_SHIFT) & 0xFF) as u32
    }

    /// The number of redundancy groups (`daos_obj_id2grp_nr`).
    pub fn groups(self) -> u32 {
        ((self.hi >> META_SHIFT) & 0xFFFF) as u32
    }

    /// The object class (`daos_obj_id2class`).
    pub fn class(self) -> ObjectClass {
        ObjectClass(self.ord() << OC_REDUN_SHIFT | self.groups())
    }

    /// True for the all-zero id.
    pub fn is_nil(self) -> bool {
        self.lo == 0 && self.hi == 0
    }

    /// True when the class is an erasure-code class (redundancy values from
    /// `OR_RS_2P1` up to the end of the erasure-code range).
    pub fn is_erasure_coded(self) -> bool {
        (sys::OR_RS_2P1..OC_BACK_COMPAT).contains(&self.ord())
    }

    /// How the object is laid out: the redundancy of its class, the number
    /// of redundancy groups written into this id when it was generated, and
    /// the shards of one group. Because the group count comes from the id,
    /// an object of a class that asks for "as many groups as possible"
    /// (`SX`, `RP_2GX`, ...) reports the count it really got.
    ///
    /// An object of one of the few classes without a redundancy value
    /// (the classes that start at a named rank, and the echo classes)
    /// carries its class id where the group count is otherwise; those
    /// classes have one group.
    ///
    /// `None` when the redundancy value of the id is not one this crate
    /// knows (see [`ObjectClass::redundancy`]).
    pub fn geometry(self) -> Option<Geometry> {
        if self.ord() == 0 {
            // `daos_oclass_fit_max` writes redundancy 0 and the class id
            // as the group count for these classes.
            let redundancy = ObjectClass(self.groups()).redundancy()?;
            return Some(Geometry {
                redundancy,
                groups: 1,
                shards_per_group: redundancy.shards(),
            });
        }
        let redundancy = redundancy_of(self.ord())?;
        Some(Geometry {
            redundancy,
            groups: self.groups(),
            shards_per_group: redundancy.shards(),
        })
    }

    /// The placement of the object by its id (see [`Placement`]).
    pub(crate) fn placement(self) -> Placement {
        if self.is_erasure_coded() {
            return Placement::ErasureCode;
        }
        if let Some(g) = self.geometry() {
            return Placement::Plain {
                groups: g.groups,
                shards: Some(g.groups.saturating_mul(g.shards_per_group)),
            };
        }
        // `daos_oclass_fit_max` writes redundancy 0 and the class id as the
        // group count for the classes below `OC_S1`.
        if self.ord() == 0 && self.groups() == OC_RP_XSF {
            return Placement::Plain {
                groups: 1,
                shards: None,
            };
        }
        Placement::Unknown
    }

    /// The shards of one redundancy group: 1 without redundancy, the number
    /// of copies of a replicated class, data plus parity cells of an
    /// erasure-code class. `None` as for [`ObjectId::geometry`].
    pub fn shards_per_group(self) -> Option<u32> {
        self.geometry().map(|g| g.shards_per_group)
    }

    /// Build `hi` the way `daos_obj_generate_oid` does: keep the low 32
    /// bits, write type, redundancy and groups into the upper 32.
    #[cfg(test)]
    pub(crate) fn encode(lo: u64, hi32: u32, ty: u32, ord: u32, groups: u32) -> ObjectId {
        let hi = (u64::from(ty) << TYPE_SHIFT)
            | (u64::from(ord & 0xFF) << CLASS_SHIFT)
            | (u64::from(groups.min(sys::MAX_NUM_GROUPS)) << META_SHIFT)
            | u64::from(hi32);
        ObjectId { lo, hi }
    }

    pub(crate) fn raw(self) -> sys::daos_obj_id_t {
        sys::daos_obj_id_t {
            lo: self.lo,
            hi: self.hi,
        }
    }
}

/// DAOS object type (`enum daos_otype_t`). Decides how keys are compared
/// and which API may open the object.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ObjectType {
    /// Multi-level KV with hashed dkeys and akeys (the default).
    MultiHashed,
    /// Integer (8-byte) dkeys.
    DkeyUint64,
    /// Integer (8-byte) akeys.
    AkeyUint64,
    /// Integer dkeys and akeys.
    MultiUint64,
    /// Lexical dkeys.
    DkeyLexical,
    /// Lexical akeys.
    AkeyLexical,
    /// Lexical dkeys and akeys.
    MultiLexical,
    /// Flat KV with hashed keys (the `daos::kv` API). Has [one value for a
    /// dkey](crate::obj#one-value-for-a-dkey), as all types from here on.
    KvHashed,
    /// Flat KV with integer keys (object API only, see `daos::kv`).
    KvUint64,
    /// Flat KV with lexical keys.
    KvLexical,
    /// Array with its cell and chunk size stored in the object.
    Array,
    /// Array whose cell and chunk size the caller supplies.
    ArrayAttr,
    /// Byte array without metadata (DFS files use this type).
    ArrayByte,
}

impl ObjectType {
    /// All named types, for tests and the probe lines.
    pub(crate) const ALL: [(ObjectType, &'static str, u32); 13] = [
        (ObjectType::MultiHashed, "DAOS_OT_MULTI_HASHED", 0),
        (ObjectType::DkeyUint64, "DAOS_OT_DKEY_UINT64", 2),
        (ObjectType::AkeyUint64, "DAOS_OT_AKEY_UINT64", 3),
        (ObjectType::MultiUint64, "DAOS_OT_MULTI_UINT64", 4),
        (ObjectType::DkeyLexical, "DAOS_OT_DKEY_LEXICAL", 5),
        (ObjectType::AkeyLexical, "DAOS_OT_AKEY_LEXICAL", 6),
        (ObjectType::MultiLexical, "DAOS_OT_MULTI_LEXICAL", 7),
        (ObjectType::KvHashed, "DAOS_OT_KV_HASHED", 8),
        (ObjectType::KvUint64, "DAOS_OT_KV_UINT64", 9),
        (ObjectType::KvLexical, "DAOS_OT_KV_LEXICAL", 10),
        (ObjectType::Array, "DAOS_OT_ARRAY", 11),
        (ObjectType::ArrayAttr, "DAOS_OT_ARRAY_ATTR", 12),
        (ObjectType::ArrayByte, "DAOS_OT_ARRAY_BYTE", 13),
    ];

    /// The `DAOS_OT_*` value.
    pub fn value(self) -> u32 {
        Self::ALL
            .iter()
            .find(|e| e.0 == self)
            .map(|e| e.2)
            .expect("every type is in the table")
    }

    fn from_raw(v: u32) -> Option<ObjectType> {
        Self::ALL.iter().find(|e| e.2 == v).map(|e| e.0)
    }

    /// dkeys are 8-byte integers (`daos_is_dkey_uint64_type`).
    pub fn dkey_is_u64(self) -> bool {
        matches!(
            self,
            ObjectType::ArrayByte
                | ObjectType::MultiUint64
                | ObjectType::DkeyUint64
                | ObjectType::KvUint64
                | ObjectType::Array
                | ObjectType::ArrayAttr
        )
    }

    /// akeys are 8-byte integers (`daos_is_akey_uint64_type`).
    pub fn akey_is_u64(self) -> bool {
        matches!(self, ObjectType::MultiUint64 | ObjectType::AkeyUint64)
    }

    /// A flat KV type (`daos_is_kv_type`).
    pub fn is_kv(self) -> bool {
        matches!(
            self,
            ObjectType::KvHashed | ObjectType::KvUint64 | ObjectType::KvLexical
        )
    }

    /// Whether the dkeys of an erasure-code object of this type (with
    /// `akeys`, the akeys of one of its dkeys) are listed as libdaos merges
    /// them. The client merges the keys of several shards by the hash of the
    /// key, or by value when the type has integer dkeys; it looks at the dkey
    /// type for akeys too.
    ///
    /// Lexical keys, and integer akeys under other dkeys, come from the
    /// servers in another order, so many are returned twice. An akey that is
    /// not 8 bytes long under integer dkeys ends the process in an assertion
    /// of libdaos. A full group asks one shard for akeys and merges nothing,
    /// but the loss of a shard changes that under a running program, so such
    /// types are refused in every state of the object.
    pub(crate) fn ec_listing_merges(self, akeys: bool) -> bool {
        if akeys {
            matches!(
                self,
                ObjectType::MultiHashed
                    | ObjectType::DkeyLexical
                    | ObjectType::KvHashed
                    | ObjectType::KvLexical
                    | ObjectType::MultiUint64
            )
        } else {
            !matches!(
                self,
                ObjectType::DkeyLexical | ObjectType::MultiLexical | ObjectType::KvLexical
            )
        }
    }

    /// An array type (`daos_is_array_type`).
    pub fn is_array(self) -> bool {
        matches!(
            self,
            ObjectType::Array | ObjectType::ArrayAttr | ObjectType::ArrayByte
        )
    }

    /// The servers keep one value for a dkey, whatever the name of the akey.
    pub(crate) fn one_value(self) -> bool {
        self.is_kv() || self.is_array()
    }
}

/// An object class id (`daos_oclass_id_t`): redundancy in the upper 8 bits,
/// group count in the low 16.
///
/// Only a few classes are compiled in (their ids are equal in DAOS 2.6.0,
/// 2.6.4 and 2.8.1). Every other class is looked up by name in the loaded
/// library with [`ObjectClass::from_name`], so the library decides what
/// exists (for example the `EC_*P3*` classes of 2.6.4 and later).
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Default)]
pub struct ObjectClass(u32);

macro_rules! classes {
    ($( $(#[$m:meta])* $name:ident = $c:literal ($ord:expr, $grp:expr) ),* $(,)?) => {
        impl ObjectClass {
            $( $(#[$m])* pub const $name: ObjectClass = ObjectClass(($ord) << OC_REDUN_SHIFT | ($grp)); )*

            /// Compiled-in classes with their C names, for the probe lines.
            pub(crate) const NAMED: &'static [(&'static str, ObjectClass)] = &[
                $( ($c, ObjectClass::$name), )*
            ];
        }
    };
}

const X: u32 = sys::MAX_NUM_GROUPS;

classes! {
    /// No redundancy, one group.
    S1 = "OC_S1" (1, 1),
    /// No redundancy, as many groups as targets.
    SX = "OC_SX" (1, X),
    /// Two replicas, one group.
    RP_2G1 = "OC_RP_2G1" (8, 1),
    /// Two replicas, all groups.
    RP_2GX = "OC_RP_2GX" (8, X),
    /// Three replicas, one group.
    RP_3G1 = "OC_RP_3G1" (9, 1),
    /// Three replicas, all groups.
    RP_3GX = "OC_RP_3GX" (9, X),
    /// Erasure code 2+1, one group.
    EC_2P1G1 = "OC_EC_2P1G1" (32, 1),
    /// Erasure code 2+1, all groups.
    EC_2P1GX = "OC_EC_2P1GX" (32, X),
    /// Erasure code 4+1, one group.
    EC_4P1G1 = "OC_EC_4P1G1" (34, 1),
    /// Erasure code 4+1, all groups.
    EC_4P1GX = "OC_EC_4P1GX" (34, X),
    /// Erasure code 4+2, one group.
    EC_4P2G1 = "OC_EC_4P2G1" (35, 1),
    /// Erasure code 4+2, all groups.
    EC_4P2GX = "OC_EC_4P2GX" (35, X),
    /// Erasure code 8+2, one group.
    EC_8P2G1 = "OC_EC_8P2G1" (37, 1),
    /// Erasure code 8+2, all groups.
    EC_8P2GX = "OC_EC_8P2GX" (37, X),
    /// Erasure code 16+2, one group.
    EC_16P2G1 = "OC_EC_16P2G1" (39, 1),
    /// Erasure code 16+2, all groups.
    EC_16P2GX = "OC_EC_16P2GX" (39, X),
}

/// The redundancy of an object class, decoded from its id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ClassRedundancy {
    /// One copy of the data.
    None,
    /// Every shard of a group holds a full copy.
    Replicated {
        /// Copies per group.
        copies: u16,
    },
    /// Reed-Solomon erasure code.
    ErasureCode {
        /// Data cells per group.
        data: u16,
        /// Parity cells per group.
        parity: u16,
    },
}

impl ClassRedundancy {
    /// Shards of one redundancy group.
    fn shards(self) -> u32 {
        match self {
            ClassRedundancy::None => 1,
            ClassRedundancy::Replicated { copies } => u32::from(copies),
            ClassRedundancy::ErasureCode { data, parity } => u32::from(data) + u32::from(parity),
        }
    }
}

/// The layout of one object ([`ObjectId::geometry`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct Geometry {
    /// Redundancy of the object's class.
    pub redundancy: ClassRedundancy,
    /// Redundancy groups of this object.
    pub groups: u32,
    /// Shards of one group.
    pub shards_per_group: u32,
}

/// Replica counts of the redundancy values `OR_RP_2` to `OR_RP_128`
/// (`enum daos_obj_redun`, `daos_obj_class.h`; the same in DAOS 2.6.4 and
/// 2.8.1), in the order of the enum from `OR_RP_2` on.
const REPLICAS: [u16; 13] = [2, 3, 4, 5, 6, 8, 12, 16, 24, 32, 48, 64, 128];
/// `OR_RP_1`: one copy.
const OR_RP_1: u32 = 1;
/// `OR_RP_2`: first replicated redundancy value.
const OR_RP_2: u32 = 8;
/// Data and parity cells of the redundancy values from `OR_RS_2P1` on, in
/// the order of the enum.
const ERASURE: [(u16, u16); 11] = [
    (2, 1),
    (2, 2),
    (4, 1),
    (4, 2),
    (8, 1),
    (8, 2),
    (16, 1),
    (16, 2),
    (4, 3),
    (8, 3),
    (16, 3),
];

/// Classes whose id has no redundancy value in its upper bits, with the
/// replica count their definition gives (`daos_obj_classes` in
/// `src/object/obj_class_def.c`, ids from `src/include/daos/object.h`): the
/// echo classes and the classes that start at a named rank.
const LEGACY: [(u32, u16); 7] = [
    (14, 1),
    (15, 2),
    (16, 3),
    (17, 4),
    (18, 1),
    (19, 2),
    (20, 3),
];

/// The redundancy of a redundancy value (`enum daos_obj_redun`).
fn redundancy_of(ord: u32) -> Option<ClassRedundancy> {
    if ord == OR_RP_1 {
        return Some(ClassRedundancy::None);
    }
    if let Some(copies) = ord
        .checked_sub(OR_RP_2)
        .and_then(|i| REPLICAS.get(i as usize))
    {
        return Some(ClassRedundancy::Replicated { copies: *copies });
    }
    ord.checked_sub(sys::OR_RS_2P1)
        .and_then(|i| ERASURE.get(i as usize))
        .map(|(data, parity)| ClassRedundancy::ErasureCode {
            data: *data,
            parity: *parity,
        })
}

impl fmt::Debug for ObjectClass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match Self::NAMED.iter().find(|e| e.1 == *self) {
            Some((name, _)) => write!(f, "ObjectClass({name})"),
            None => write!(f, "ObjectClass({:#x})", self.0),
        }
    }
}

impl ObjectClass {
    /// `OC_UNKNOWN`: let DAOS choose from the container's redundancy factor
    /// and the hints.
    pub const UNKNOWN: ObjectClass = ObjectClass(0);

    /// The class id.
    pub fn id(self) -> u32 {
        self.0
    }

    /// From a class id.
    pub fn from_id(id: u32) -> ObjectClass {
        ObjectClass(id)
    }

    /// True for an erasure-code class (redundancy values from `OR_RS_2P1`
    /// up to the end of the erasure-code range).
    pub(crate) fn is_erasure_coded(self) -> bool {
        (sys::OR_RS_2P1..OC_BACK_COMPAT).contains(&(self.0 >> OC_REDUN_SHIFT))
    }

    /// The redundancy this class id stands for, decoded without the
    /// library: none, a number of replicas, or the data and parity cells of
    /// an erasure code. Works for every class id of DAOS 2.6.4 to 2.8.1,
    /// also for classes this crate has no constant for and for the class of
    /// an object ([`ObjectId::class`]).
    ///
    /// `None` for [`ObjectClass::UNKNOWN`], for an id whose redundancy value
    /// this crate does not know, and for a class whose replica count is
    /// chosen when an object is made (`RP_XSF`).
    pub fn redundancy(self) -> Option<ClassRedundancy> {
        match self.0 >> OC_REDUN_SHIFT {
            0 => LEGACY.iter().find(|e| e.0 == self.0).map(|e| match e.1 {
                1 => ClassRedundancy::None,
                copies => ClassRedundancy::Replicated { copies },
            }),
            ord => redundancy_of(ord),
        }
    }

    /// Look a class up by name (for example `"RP_2G1"` or `"EC_4P3GX"`) in
    /// the loaded library (`daos_oclass_name2id`). Needs a completed
    /// [`init`](crate::init); with another backend (the in-memory one of
    /// the `mock` feature) use [`Container::class_from_name`].
    pub fn from_name(name: &str) -> Result<ObjectClass> {
        let rt = crate::runtime::runtime()?;
        Self::from_name_on(rt.backend.as_ref(), name)
    }

    /// The class name from the loaded library (`daos_oclass_id2name`).
    /// Needs a completed [`init`](crate::init); with another backend use
    /// [`Container::class_name`].
    pub fn name(self) -> Result<String> {
        let rt = crate::runtime::runtime()?;
        self.name_on(rt.backend.as_ref())
    }

    fn from_name_on(backend: &dyn Raw, name: &str) -> Result<ObjectClass> {
        crate::conn::require(backend, crate::sys::api::Group::Object)?;
        let c = crate::conn::cstring(name, "class names must not contain NUL")?;
        // SAFETY: NUL-terminated name; the call only reads it.
        let id = unsafe { backend.daos_oclass_name2id(c.as_ptr()) };
        if id <= 0 {
            return Err(Error::InvalidArgument("unknown object class name"));
        }
        Ok(ObjectClass(id as u32))
    }

    fn name_on(self, backend: &dyn Raw) -> Result<String> {
        crate::conn::require(backend, crate::sys::api::Group::Object)?;
        let mut buf = [0 as std::ffi::c_char; sys::MAX_OBJ_CLASS_NAME_LEN + 1];
        // SAFETY: the buffer holds MAX_OBJ_CLASS_NAME_LEN characters plus the
        // terminator, the size libdaos writes at most.
        let rc = unsafe { backend.daos_oclass_id2name(self.0, buf.as_mut_ptr()) };
        if rc < 0 {
            return Err(Error::InvalidArgument("unknown object class id"));
        }
        Ok(crate::pool::c_label(&buf))
    }
}

impl Container {
    /// As [`ObjectClass::from_name`], through the library or backend of
    /// this container.
    pub fn class_from_name(&self, name: &str) -> Result<ObjectClass> {
        self.conn.stamp.check()?;
        ObjectClass::from_name_on(self.backend(), name)
    }

    /// As [`ObjectClass::name`], through the library or backend of this
    /// container.
    pub fn class_name(&self, class: ObjectClass) -> Result<String> {
        self.conn.stamp.check()?;
        class.name_on(self.backend())
    }
}

/// Redundancy hint (`DAOS_OCH_RDD_*`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum Redundancy {
    /// No hint: the container's redundancy factor decides.
    #[default]
    Default,
    /// No redundancy.
    None,
    /// Replication.
    Replicated,
    /// Erasure code.
    ErasureCode,
}

/// Sharding hint (`DAOS_OCH_SHD_*`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum Sharding {
    /// No hint: all groups for arrays and flat KV, one group otherwise.
    #[default]
    Default,
    /// One group.
    Tiny,
    /// max(128, 25%) of the targets.
    Regular,
    /// max(256, 50%).
    High,
    /// max(1024, 80%) on DAOS 2.6.4, max(1024, 70%) on 2.8.1.
    Extended,
    /// All targets.
    Max,
}

/// Hints for [`Container::generate_oid`](crate::Container::generate_oid)
/// with [`ObjectClass::UNKNOWN`]; ignored for any other class.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ClassHints {
    /// Redundancy hint.
    pub redundancy: Redundancy,
    /// Sharding hint.
    pub sharding: Sharding,
}

impl ClassHints {
    /// The `daos_oclass_hints_t` bits.
    pub fn bits(self) -> u16 {
        let r = match self.redundancy {
            Redundancy::Default => 0,
            Redundancy::None => 1 << 1,
            Redundancy::Replicated => 1 << 2,
            Redundancy::ErasureCode => 1 << 3,
        };
        let s = match self.sharding {
            Sharding::Default => 0,
            Sharding::Tiny => 1 << 5,
            Sharding::Regular => 1 << 6,
            Sharding::High => 1 << 7,
            Sharding::Extended => 1 << 8,
            Sharding::Max => 1 << 9,
        };
        r | s
    }
}

/// `DAOS_OCH_*` names and values, for the probe lines.
#[cfg(test)]
const HINT_NAMES: [(&str, u32); 10] = [
    ("DAOS_OCH_RDD_DEF", 1 << 0),
    ("DAOS_OCH_RDD_NO", 1 << 1),
    ("DAOS_OCH_RDD_RP", 1 << 2),
    ("DAOS_OCH_RDD_EC", 1 << 3),
    ("DAOS_OCH_SHD_DEF", 1 << 4),
    ("DAOS_OCH_SHD_TINY", 1 << 5),
    ("DAOS_OCH_SHD_REG", 1 << 6),
    ("DAOS_OCH_SHD_HI", 1 << 7),
    ("DAOS_OCH_SHD_EXT", 1 << 8),
    ("DAOS_OCH_SHD_MAX", 1 << 9),
];

/// Test vectors printed by the probe: (type, redundancy, groups, low 32).
#[cfg(test)]
const OID_VECTORS: [(u32, u32, u32, u32); 3] = [
    (8, 1, 1, 0x1234_5678),
    (13, 34, 65535, 0x9abc_def0),
    (4, 9, 16, 0),
];

/// Lines of the ABI probe that describe this module, in the probe's order.
#[cfg(test)]
pub(crate) fn probe_lines() -> Vec<String> {
    let mut v = Vec::new();
    for (_, name, value) in ObjectType::ALL {
        v.push(format!("const {name} {value}"));
    }
    for (name, class) in ObjectClass::NAMED {
        v.push(format!("const {name} {}", class.id()));
    }
    for (name, value) in HINT_NAMES {
        v.push(format!("const {name} {value}"));
    }
    v.push(format!("const OR_RP_1 {OR_RP_1}"));
    for (i, copies) in REPLICAS.iter().enumerate() {
        v.push(format!("const OR_RP_{copies} {}", OR_RP_2 + i as u32));
    }
    for (i, (data, parity)) in ERASURE.iter().enumerate() {
        v.push(format!(
            "const OR_RS_{data}P{parity} {}",
            sys::OR_RS_2P1 + i as u32
        ));
    }
    for (ty, ord, grp, low) in OID_VECTORS {
        let oid = ObjectId::encode(1, low, ty, ord, grp);
        let raw_type = (oid.hi >> TYPE_SHIFT) as u32;
        v.push(format!(
            "oid {} {} {} {}",
            oid.hi,
            raw_type,
            oid.class().id(),
            oid.groups()
        ));
    }
    v
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_types_that_can_be_listed() {
        use ObjectType::*;
        // Type, dkeys, akeys.
        let table = [
            (MultiHashed, true, true),
            (DkeyUint64, true, false),
            (AkeyUint64, true, false),
            (MultiUint64, true, true),
            (DkeyLexical, false, true),
            (AkeyLexical, true, false),
            (MultiLexical, false, false),
            (KvHashed, true, true),
            (KvUint64, true, false),
            (KvLexical, false, true),
            (Array, true, false),
            (ArrayAttr, true, false),
            (ArrayByte, true, false),
        ];
        for ((ty, dkeys, akeys), (all, ..)) in table.into_iter().zip(ObjectType::ALL) {
            assert_eq!(ty, all);
            assert_eq!(ty.ec_listing_merges(false), dkeys, "dkeys of {ty:?}");
            assert_eq!(ty.ec_listing_merges(true), akeys, "akeys of {ty:?}");
        }
        assert_eq!(table.len(), ObjectType::ALL.len());
    }

    #[test]
    fn class_geometry_from_object_ids() {
        use ClassRedundancy::{ErasureCode, Replicated};
        let id = |class: ObjectClass, groups: u32| {
            ObjectId::encode(
                7,
                0x55,
                ObjectType::ArrayByte.value(),
                class.id() >> OC_REDUN_SHIFT,
                groups,
            )
        };
        let geometry = |redundancy, groups, shards_per_group| {
            Some(Geometry {
                redundancy,
                groups,
                shards_per_group,
            })
        };
        // One copy.
        assert_eq!(ObjectClass::S1.redundancy(), Some(ClassRedundancy::None));
        assert_eq!(
            id(ObjectClass::S1, 1).geometry(),
            geometry(ClassRedundancy::None, 1, 1)
        );
        // RP_3G2: a class this crate has no constant for.
        let rp_3g2 = ObjectClass::from_id(9 << OC_REDUN_SHIFT | 2);
        assert_eq!(rp_3g2.redundancy(), Some(Replicated { copies: 3 }));
        assert_eq!(
            id(rp_3g2, 2).geometry(),
            geometry(Replicated { copies: 3 }, 2, 3)
        );
        assert_eq!(id(rp_3g2, 2).shards_per_group(), Some(3));
        // EC_2P1G1.
        let ec = ErasureCode { data: 2, parity: 1 };
        assert_eq!(ObjectClass::EC_2P1G1.redundancy(), Some(ec));
        assert_eq!(id(ObjectClass::EC_2P1G1, 1).geometry(), geometry(ec, 1, 3));
        // An object of a class with "all groups" that got 7 of them: the
        // count comes from the id, and its class is no named one.
        let seven = id(ObjectClass::RP_2GX, 7);
        assert_ne!(seven.class(), ObjectClass::RP_2GX);
        assert_eq!(seven.geometry(), geometry(Replicated { copies: 2 }, 7, 2));
        assert_eq!(seven.class().redundancy(), Some(Replicated { copies: 2 }));
        // Every redundancy value of the header, in its order.
        let replicas = [2, 3, 4, 5, 6, 8, 12, 16, 24, 32, 48, 64, 128];
        for (i, copies) in replicas.into_iter().enumerate() {
            assert_eq!(
                redundancy_of(8 + i as u32),
                Some(Replicated { copies }),
                "OR_RP_{copies}"
            );
        }
        assert_eq!(redundancy_of(20), Some(Replicated { copies: 128 }));
        assert_eq!(redundancy_of(21), None);
        assert_eq!(
            ObjectClass::EC_16P2GX.redundancy(),
            Some(ErasureCode {
                data: 16,
                parity: 2
            })
        );
        assert_eq!(
            redundancy_of(42),
            Some(ErasureCode {
                data: 16,
                parity: 3
            })
        );
        assert_eq!(redundancy_of(40), Some(ErasureCode { data: 4, parity: 3 }));
        // A legacy id: three replicas starting at a named rank.
        assert_eq!(
            ObjectClass::from_id(20).redundancy(),
            Some(Replicated { copies: 3 })
        );
        assert_eq!(
            ObjectClass::from_id(14).redundancy(),
            Some(ClassRedundancy::None)
        );
        // RP_XSF (80) has no fixed replica count; 51 is no class at all.
        assert_eq!(ObjectClass::from_id(80).redundancy(), None);
        assert_eq!(ObjectClass::from_id(51).redundancy(), None);
        assert_eq!(ObjectClass::UNKNOWN.redundancy(), None);
        // Unknown redundancy values: between the ranges and after them.
        for ord in [2, 7, 21, 31, 43, 49, 50, 255] {
            assert_eq!(redundancy_of(ord), None, "{ord}");
            assert_eq!(
                ObjectClass::from_id(ord << OC_REDUN_SHIFT | 1).redundancy(),
                None
            );
            let oid = ObjectId::encode(1, 0, 0, ord, 1);
            assert_eq!(oid.geometry(), None, "{ord}");
            assert_eq!(oid.shards_per_group(), None, "{ord}");
        }
        assert_eq!(ObjectId::default().geometry(), None);
        // An object of a legacy class: no redundancy value in the id, the
        // class id in place of the group count. Three replicas from a
        // named rank, one group.
        let legacy = ObjectId::encode(1, 0, 0, 0, 20);
        assert_eq!(legacy.class().redundancy(), Some(Replicated { copies: 3 }));
        assert_eq!(legacy.geometry(), geometry(Replicated { copies: 3 }, 1, 3));
        assert_eq!(legacy.shards_per_group(), Some(3));
        assert_eq!(
            ObjectId::encode(1, 0, 0, 0, 14).geometry(),
            geometry(ClassRedundancy::None, 1, 1)
        );
        // Not one of them: no geometry.
        for not_a_class in [1, 13, 21, 80, 0xFFFF] {
            assert_eq!(ObjectId::encode(1, 0, 0, 0, not_a_class).geometry(), None);
        }
        // The older answers are unchanged.
        assert_eq!(seven.groups(), 7);
        assert!(!seven.is_erasure_coded());
        assert!(id(ObjectClass::EC_2P1G1, 1).is_erasure_coded());
    }

    #[test]
    fn decode_and_classify() {
        let oid = ObjectId::encode(5, 0x1234_5678, ObjectType::ArrayByte.value(), 34, 65535);
        assert_eq!(oid.object_type(), Some(ObjectType::ArrayByte));
        assert_eq!(oid.class(), ObjectClass::EC_4P1GX);
        assert!(oid.is_erasure_coded());
        assert_eq!(oid.hi & 0xFFFF_FFFF, 0x1234_5678);
        assert_eq!(oid.to_string(), format!("{}.5", oid.hi));
        let oid = ObjectId::encode(5, 0, ObjectType::KvHashed.value(), 8, 1);
        assert_eq!(oid.class(), ObjectClass::RP_2G1);
        assert!(!oid.is_erasure_coded());
        assert!(ObjectType::KvUint64.dkey_is_u64());
        assert!(ObjectType::Array.dkey_is_u64());
        assert!(!ObjectType::KvHashed.dkey_is_u64());
        assert!(ObjectType::MultiUint64.akey_is_u64());
        assert!(!ObjectType::DkeyUint64.akey_is_u64());
        assert_eq!(ObjectClass::S1.id(), 16_777_217);
        assert_eq!(ObjectClass::SX.id(), 16_842_751);
        assert_eq!(ObjectClass::EC_16P2GX.id(), 654_376_959);
        assert_eq!(
            ClassHints {
                redundancy: Redundancy::Replicated,
                sharding: Sharding::Max
            }
            .bits(),
            (1 << 2) | (1 << 9)
        );
        assert_eq!(ClassHints::default().bits(), 0);
        assert!(ObjectId::default().is_nil());
    }
}
