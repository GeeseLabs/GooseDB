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

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::UNIX_EPOCH;

    use goose_ir::GlobalContext;
    use goose_ir::runtime::SimRuntime;

    use super::*;

    const HOUR_MS: u64 = 3_600_000;

    #[test]
    fn deadlines_follow_virtual_time_across_a_day_and_restore_on_exit() {
        let runtime = SimRuntime::from_seed(3);
        let context = GlobalContext::isolated()
            .fixed_time(UNIX_EPOCH + Duration::from_secs(1_000))
            .simulation(runtime.clone())
            .build();
        let _entered = context.enter();
        assert_eq!(QueryDeadline::current(), QueryDeadline::default());
        let day = QueryDeadline::after_ms(Some(24 * HOUR_MS));
        let hour = QueryDeadline::after_ms(Some(HOUR_MS));
        {
            let _day = day.enter();
            assert_eq!(QueryDeadline::current(), day);
            {
                // A nested deadline keeps the earlier of the two.
                let _hour = hour.enter();
                assert_eq!(QueryDeadline::current(), hour);
                let _later = QueryDeadline::after_ms(Some(2 * HOUR_MS)).enter();
                assert_eq!(QueryDeadline::current(), hour);
                runtime.advance_by(HOUR_MS * 1_000_000);
                assert_eq!(QueryDeadline::current().remaining_ms(), Some(0));
                {
                    // Cleanup replaces the expired deadline and restores it afterward.
                    let _cleanup = QueryDeadline::default().replace();
                    assert_eq!(QueryDeadline::current().remaining_ms(), None);
                }
                assert_eq!(QueryDeadline::current(), hour);
            }
            assert_eq!(QueryDeadline::current(), day);
            assert_eq!(day.remaining_ms(), Some(23 * HOUR_MS));
            assert_eq!(
                day.cap(Duration::from_secs(1)),
                Duration::from_secs(1),
                "a short wait is not shortened"
            );
            runtime.advance_by(23 * HOUR_MS * 1_000_000);
            assert_eq!(day.remaining_ms(), Some(0));
            assert_eq!(day.cap(Duration::from_secs(1)), Duration::ZERO);
        }
        assert_eq!(QueryDeadline::current(), QueryDeadline::default());
        // The wall clock moved with virtual time from its fixed start.
        assert_eq!(
            context.now_unix_millis(),
            1_000_000 + i64::try_from(24 * HOUR_MS).unwrap()
        );
    }

    #[test]
    fn deadlines_expire_under_a_fixed_wall_clock() {
        let clock = Arc::new(goose_ir::runtime::SimClock::new(0));
        let context = GlobalContext::isolated()
            .unix_micros(0)
            .monotonic_clock(clock.clone())
            .build();
        let _entered = context.enter();
        let deadline = QueryDeadline::after_ms(Some(50));
        clock.advance_by(20_000_000);
        assert_eq!(deadline.remaining_ms(), Some(30));
        clock.advance_by(40_000_000);
        assert_eq!(deadline.remaining_ms(), Some(0));
        assert_eq!(context.now_unix_micros(), 0);
    }

    #[test]
    fn the_earliest_deadline_wins_in_either_order() {
        let clock = Arc::new(goose_ir::runtime::SimClock::new(0));
        let context = GlobalContext::isolated()
            .monotonic_clock(clock.clone())
            .build();
        let _entered = context.enter();
        let near = QueryDeadline::after_ms(Some(5));
        let far = QueryDeadline::after_ms(Some(50));
        let none = QueryDeadline::default();
        assert_eq!(near.earliest(far), near);
        assert_eq!(far.earliest(near), near);
        assert_eq!(none.earliest(far), far);
        assert_eq!(far.earliest(none), far);
        assert_eq!(none.earliest(none), none);
        {
            let _outer = near.enter();
            // A looser deadline never extends the one already active.
            let _inner = far.enter();
            assert_eq!(QueryDeadline::current(), near);
        }
        assert_eq!(QueryDeadline::current(), none);
    }

    #[test]
    fn deadlines_keep_nanosecond_precision_and_saturate_in_one_unit() {
        let clock = Arc::new(goose_ir::runtime::SimClock::new(1_500_000));
        let context = GlobalContext::isolated()
            .monotonic_clock(clock.clone())
            .build();
        let _entered = context.enter();
        let deadline = QueryDeadline::after_ms(Some(2));
        assert_eq!(deadline.remaining_ns(), Some(2_000_000));
        clock.advance_by(1_999_999);
        // One nanosecond left is not expired.
        assert_eq!(deadline.remaining_ns(), Some(1));
        assert_eq!(deadline.remaining_ms(), Some(1));
        assert_eq!(
            deadline.cap(Duration::from_secs(1)),
            Duration::from_nanos(1)
        );
        clock.advance_by(1);
        assert_eq!(deadline.remaining_ms(), Some(0));

        // Near the end of the clock's range both units saturate together.
        clock.advance_to(u64::MAX - 10);
        let late = QueryDeadline::after_ms(Some(u64::MAX));
        assert_eq!(late.remaining_ns(), Some(10));
        assert_eq!(late.remaining_ms(), Some(1));
        clock.advance_to(u64::MAX);
        assert_eq!(late.remaining_ms(), Some(0));
    }
}
