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

use goose_common::TenantTag;
use goose_common::wfq::*;

#[test]
fn first_returning_tenant_sets_the_floor_before_any_new_charge() {
    let a = TenantTag::new("served", 100).unwrap();
    let b = TenantTag::new("waiting", 100).unwrap();
    let mut c = WfqClock::new(5);
    c.activate(&b);
    c.activate(&a);
    c.charge(&a, 1_000);
    c.deactivate(&a);
    c.deactivate(&b);
    c.activate(&a);
    c.activate(&b);
    assert_eq!(c.vruntime(b.id()), cost_to_vdelta(995, 100));
}

#[test]
fn watermark_survives_an_idle_pool_and_concurrent_wakeups() {
    let mut clock = WfqClock::new(5);
    let first = TenantTag::new("first", 100).unwrap();
    clock.activate(&first);
    clock.charge(&first, 10_000);
    clock.deactivate(&first);
    for i in 0..20 {
        let fresh = TenantTag::new(format!("fresh{i}"), 100).unwrap();
        clock.activate(&fresh);
        assert_eq!(clock.vruntime(fresh.id()), cost_to_vdelta(9_995, 100));
    }
    clock.activate(&first);
    assert_eq!(clock.vruntime(first.id()), cost_to_vdelta(10_000, 100));
}

#[test]
fn weighted_service_is_invariant_to_connections() {
    for weights in [vec![100, 300], vec![100, 300, 100]] {
        let tags: Vec<_> = weights
            .iter()
            .enumerate()
            .map(|(i, w)| TenantTag::new(format!("t{i}"), *w).unwrap())
            .collect();
        let mut clock = WfqClock::new(0);
        for t in &tags {
            clock.activate(t);
        }
        for _ in 1..10 {
            clock.activate(&tags[0]);
        }
        for _ in 0..weights.iter().sum::<u32>() {
            let next = tags.iter().min_by_key(|t| clock.vruntime(t.id())).unwrap();
            clock.charge(next, 3);
        }
        for (s, w) in clock.snapshot().iter().zip(weights) {
            assert_eq!(s.completed_ops, u64::from(w));
        }
        assert_eq!(clock.snapshot()[0].active_refs, 10);
    }
}

#[test]
fn wakes_clamp_lag_and_live_weights_preserve_accumulated_service() {
    let mut c = WfqClock::new(5);
    let old = TenantTag::new("first", 100).unwrap();
    let running = TenantTag::new("running", 100).unwrap();
    c.activate(&old);
    c.deactivate(&old);
    c.activate(&running);
    c.charge(&running, 1000);
    c.activate(&old);
    assert_eq!(c.vruntime("first"), cost_to_vdelta(995, 100));
    c.activate(&TenantTag::new("first", 300).unwrap());
    assert_eq!(c.vruntime("first"), cost_to_vdelta(995, 100));
    c.charge(&old, 3);
    assert_eq!(c.vruntime("first"), cost_to_vdelta(996, 100));
    for i in 0..=MAX_IDLE_TENANTS {
        let t = TenantTag::new(format!("idle{i}"), 1).unwrap();
        c.activate(&t);
        c.deactivate(&t);
    }
    let snapshot = c.snapshot();
    assert_eq!(snapshot.len(), MAX_IDLE_TENANTS + 2);
    assert!(!snapshot.iter().any(|s| s.tenant_id == "idle0"));
    assert_eq!(c.active_tenants(), 2);
}
