// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Shared `rkyv` serialization adapters for portable integer widths, duplicate-free maps,
//! and logical-only AST variants that must never cross the physical wire boundary.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt;

use rkyv::Archive;
use rkyv::Archived;
use rkyv::Deserialize;
use rkyv::Place;
use rkyv::Serialize;
use rkyv::rancor::Fallible;
use rkyv::rancor::Source;
use rkyv::ser::Allocator;
use rkyv::ser::Writer;
use rkyv::with::ArchiveWith;
use rkyv::with::AsVec;
use rkyv::with::DeserializeWith;
use rkyv::with::SerializeWith;

#[derive(Debug)]
pub struct WireDecodeError(pub &'static str);

impl fmt::Display for WireDecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for WireDecodeError {}

/// Serializes `usize` losslessly as a 64-bit little-endian integer regardless of `rkyv`'s
/// `pointer_width_*` setting, and validates address-space bounds on decode.
pub struct UsizeAsU64;

impl ArchiveWith<usize> for UsizeAsU64 {
    type Archived = Archived<u64>;
    type Resolver = ();

    fn resolve_with(field: &usize, _: Self::Resolver, out: Place<Self::Archived>) {
        (*field as u64).resolve((), out);
    }
}

impl<S: Fallible + ?Sized> SerializeWith<usize, S> for UsizeAsU64 {
    fn serialize_with(_: &usize, _: &mut S) -> Result<Self::Resolver, S::Error> {
        Ok(())
    }
}

impl<D> DeserializeWith<Archived<u64>, usize, D> for UsizeAsU64
where
    D: Fallible + ?Sized,
    D::Error: Source,
{
    fn deserialize_with(field: &Archived<u64>, _: &mut D) -> Result<usize, D::Error> {
        usize::try_from(field.to_native())
            .map_err(|_| D::Error::new(WireDecodeError("Wire integer exceeds usize")))
    }
}

/// Marker adapter for logical-only AST payloads (such as subquery plans) that may be present
/// in an in-memory `Expr` enum but are rejected when deserializing physical expressions.
pub struct UnserializableLogical;

impl<T> ArchiveWith<T> for UnserializableLogical {
    type Archived = ();
    type Resolver = ();

    fn resolve_with(_: &T, _: Self::Resolver, out: Place<Self::Archived>) {
        out.write(());
    }
}

impl<T, S: Fallible + ?Sized> SerializeWith<T, S> for UnserializableLogical {
    fn serialize_with(_: &T, _: &mut S) -> Result<Self::Resolver, S::Error> {
        Ok(())
    }
}

impl<T, D> DeserializeWith<(), T, D> for UnserializableLogical
where
    D: Fallible + ?Sized,
    D::Error: Source,
{
    fn deserialize_with(_: &(), _: &mut D) -> Result<T, D::Error> {
        Err(D::Error::new(WireDecodeError(
            "Unresolved subquery in physical expression",
        )))
    }
}

/// Omits a `bool` from the wire archive and always restores `true` on decode.
pub struct SkipTrue;

impl ArchiveWith<bool> for SkipTrue {
    type Archived = ();
    type Resolver = ();

    fn resolve_with(_: &bool, _: Self::Resolver, out: Place<Self::Archived>) {
        out.write(());
    }
}

impl<S: Fallible + ?Sized> SerializeWith<bool, S> for SkipTrue {
    fn serialize_with(_: &bool, _: &mut S) -> Result<Self::Resolver, S::Error> {
        Ok(())
    }
}

impl<D: Fallible + ?Sized> DeserializeWith<(), bool, D> for SkipTrue {
    fn deserialize_with(_: &(), _: &mut D) -> Result<bool, D::Error> {
        Ok(true)
    }
}

/// Serializes `BTreeMap<K, V>` compactly via `AsVec` and rejects duplicate keys on decode.
pub struct UniqueBTreeMap;

impl<K: Archive, V: Archive> ArchiveWith<BTreeMap<K, V>> for UniqueBTreeMap {
    type Archived = <AsVec as ArchiveWith<BTreeMap<K, V>>>::Archived;
    type Resolver = <AsVec as ArchiveWith<BTreeMap<K, V>>>::Resolver;

    fn resolve_with(field: &BTreeMap<K, V>, resolver: Self::Resolver, out: Place<Self::Archived>) {
        AsVec::resolve_with(field, resolver, out);
    }
}

impl<K, V, S> SerializeWith<BTreeMap<K, V>, S> for UniqueBTreeMap
where
    K: Serialize<S>,
    V: Serialize<S>,
    S: Fallible + Allocator + Writer + ?Sized,
{
    fn serialize_with(
        field: &BTreeMap<K, V>,
        serializer: &mut S,
    ) -> Result<Self::Resolver, S::Error> {
        AsVec::serialize_with(field, serializer)
    }
}

impl<K, V, D> DeserializeWith<<AsVec as ArchiveWith<BTreeMap<K, V>>>::Archived, BTreeMap<K, V>, D>
    for UniqueBTreeMap
where
    K: Archive + Ord,
    V: Archive,
    K::Archived: Deserialize<K, D>,
    V::Archived: Deserialize<V, D>,
    D: Fallible + ?Sized,
    D::Error: Source,
{
    fn deserialize_with(
        field: &<AsVec as ArchiveWith<BTreeMap<K, V>>>::Archived,
        deserializer: &mut D,
    ) -> Result<BTreeMap<K, V>, D::Error> {
        let mut result = BTreeMap::new();
        for entry in field.iter() {
            let key = entry.key.deserialize(deserializer)?;
            let value = entry.value.deserialize(deserializer)?;
            if result.insert(key, value).is_some() {
                return Err(D::Error::new(WireDecodeError("Duplicate wire map key")));
            }
        }
        Ok(result)
    }
}

/// Serializes `BTreeSet<T>` compactly via `AsVec` and rejects duplicate items on decode.
pub struct UniqueBTreeSet;

impl<T: Archive> ArchiveWith<BTreeSet<T>> for UniqueBTreeSet {
    type Archived = <AsVec as ArchiveWith<BTreeSet<T>>>::Archived;
    type Resolver = <AsVec as ArchiveWith<BTreeSet<T>>>::Resolver;

    fn resolve_with(field: &BTreeSet<T>, resolver: Self::Resolver, out: Place<Self::Archived>) {
        AsVec::resolve_with(field, resolver, out);
    }
}

impl<T, S> SerializeWith<BTreeSet<T>, S> for UniqueBTreeSet
where
    T: Serialize<S>,
    S: Fallible + Allocator + Writer + ?Sized,
{
    fn serialize_with(field: &BTreeSet<T>, serializer: &mut S) -> Result<Self::Resolver, S::Error> {
        AsVec::serialize_with(field, serializer)
    }
}

impl<T, D> DeserializeWith<<AsVec as ArchiveWith<BTreeSet<T>>>::Archived, BTreeSet<T>, D>
    for UniqueBTreeSet
where
    T: Archive + Ord,
    T::Archived: Deserialize<T, D>,
    D: Fallible + ?Sized,
    D::Error: Source,
{
    fn deserialize_with(
        field: &<AsVec as ArchiveWith<BTreeSet<T>>>::Archived,
        deserializer: &mut D,
    ) -> Result<BTreeSet<T>, D::Error> {
        let mut result = BTreeSet::new();
        for item in field.iter() {
            let value = item.deserialize(deserializer)?;
            if !result.insert(value) {
                return Err(D::Error::new(WireDecodeError("Duplicate wire set element")));
            }
        }
        Ok(result)
    }
}
