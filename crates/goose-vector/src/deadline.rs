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

use std::cell::Cell;
use std::time::Duration;

/// An admission deadline on this host's monotonic clock. RPCs transmit only the
/// remaining duration, because monotonic readings are meaningful in one process only.
/// The clock comes from [`goose_ir::GlobalContext::monotonic_ns`], so deadlines keep
/// expiring under a fixed wall clock and follow virtual time in a simulation. The end
/// is kept in nanoseconds; milliseconds are only an interface unit.
/// Transmit only the relative milliseconds remaining, never host-local monotonic nanoseconds.
struct RelativeDeadline;

impl rkyv::with::ArchiveWith<Option<u64>> for RelativeDeadline {
    type Archived = rkyv::option::ArchivedOption<rkyv::rend::u64_le>;
    type Resolver = <Option<u64> as rkyv::Archive>::Resolver;

    fn resolve_with(
        field: &Option<u64>,
        resolver: Self::Resolver,
        out: rkyv::Place<Self::Archived>,
    ) {
        rkyv::Archive::resolve(&QueryDeadline(*field).remaining_ms(), resolver, out);
    }
}

impl<S: rkyv::rancor::Fallible + ?Sized> rkyv::with::SerializeWith<Option<u64>, S>
    for RelativeDeadline
{
    fn serialize_with(field: &Option<u64>, serializer: &mut S) -> Result<Self::Resolver, S::Error> {
        rkyv::Serialize::serialize(&QueryDeadline(*field).remaining_ms(), serializer)
    }
}

impl<D: rkyv::rancor::Fallible + ?Sized>
    rkyv::with::DeserializeWith<rkyv::option::ArchivedOption<rkyv::rend::u64_le>, Option<u64>, D>
    for RelativeDeadline
{
    fn deserialize_with(
        field: &rkyv::option::ArchivedOption<rkyv::rend::u64_le>,
        deserializer: &mut D,
    ) -> Result<Option<u64>, D::Error> {
        let ms: Option<u64> = rkyv::Deserialize::deserialize(field, deserializer)?;
        Ok(QueryDeadline::after_ms(ms).0)
    }
}

#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub struct QueryDeadline(#[rkyv(with = RelativeDeadline)] Option<u64>);

const NS_PER_MS: u64 = 1_000_000;

thread_local! { static ACTIVE: Cell<QueryDeadline> = const { Cell::new(QueryDeadline(None)) }; }

impl QueryDeadline {
    pub fn after_ms(timeout: Option<u64>) -> Self {
        Self(timeout.map(|ms| now_ns().saturating_add(ms.saturating_mul(NS_PER_MS))))
    }
    pub fn current() -> Self {
        ACTIVE.get()
    }
    /// Time left in nanoseconds; zero once expired.
    pub fn remaining_ns(self) -> Option<u64> {
        self.0.map(|end| end.saturating_sub(now_ns()))
    }
    /// Time left in whole milliseconds, rounded up, so zero means expired.
    pub fn remaining_ms(self) -> Option<u64> {
        self.remaining_ns().map(|ns| ns.div_ceil(NS_PER_MS))
    }
    pub fn cap(self, duration: Duration) -> Duration {
        self.remaining_ns()
            .map_or(duration, |ns| duration.min(Duration::from_nanos(ns)))
    }
    /// The tighter of two deadlines; no deadline is the loosest.
    pub fn earliest(self, other: Self) -> Self {
        Self(self.0.into_iter().chain(other.0).min())
    }

    /// Restore the previous deadline when a synchronous operation leaves its thread.
    /// The thread keeps the tighter of this deadline and the one already active.
    #[must_use]
    pub fn enter(self) -> impl Drop {
        self.earliest(ACTIVE.get()).replace()
    }

    /// Installs an independent deadline for cleanup that must outlive a query.
    #[must_use]
    pub fn replace(self) -> impl Drop {
        struct Restore(QueryDeadline, std::marker::PhantomData<std::rc::Rc<()>>);
        impl Drop for Restore {
            fn drop(&mut self) {
                ACTIVE.set(self.0);
            }
        }
        Restore(ACTIVE.replace(self), std::marker::PhantomData)
    }
}
fn now_ns() -> u64 {
    goose_ir::GlobalContext::current().monotonic_ns()
}
