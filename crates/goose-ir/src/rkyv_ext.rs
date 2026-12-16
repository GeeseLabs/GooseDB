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

pub use goose_common::rkyv_ext::SkipTrue;
pub use goose_common::rkyv_ext::UniqueBTreeMap;
pub use goose_common::rkyv_ext::UniqueBTreeSet;
pub use goose_common::rkyv_ext::UsizeAsU64;
pub use goose_common::rkyv_ext::WireDecodeError;
use rkyv::Place;
use rkyv::rancor::Fallible;
use rkyv::rancor::Source;
use rkyv::with::ArchiveWith;
use rkyv::with::DeserializeWith;
use rkyv::with::SerializeWith;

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
