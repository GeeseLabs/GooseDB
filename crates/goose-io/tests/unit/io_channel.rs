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

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;
use std::time::Duration;

use goose_io::test_utils::io_channel::*;
use goose_io::test_utils::object_store::spawn_io;

struct DropFlag(Arc<AtomicBool>);
impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

#[test]
fn bounded_backpressure_and_drop_auto_abort() {
    let (tx, rx) = bounded_io_channel::<(usize, DropFlag)>(2);
    let produced = Arc::new(AtomicUsize::new(0));
    let task_dropped = Arc::new(AtomicBool::new(false));
    let item_dropped = Arc::new(AtomicBool::new(false));

    let produced_c = Arc::clone(&produced);
    let task_dropped_c = Arc::clone(&task_dropped);
    let item_dropped_c = Arc::clone(&item_dropped);

    let handle = spawn_io(async move {
        let _task_guard = DropFlag(task_dropped_c);
        for i in 0..100 {
            if tx
                .send((i, DropFlag(Arc::clone(&item_dropped_c))))
                .await
                .is_err()
            {
                break;
            }
            produced_c.fetch_add(1, Ordering::AcqRel);
        }
    });
    rx.attach_abort(handle.abort_handle());

    // After item 0 is consumed, wait for the producer to park on item 3.
    let (first, _) = rx.recv_blocking().expect("first item");
    assert_eq!(first, 0);
    let deadline = fastant::Instant::now() + Duration::from_secs(2);
    while rx.shared.state.lock().producer_waiters.is_empty() {
        assert!(fastant::Instant::now() < deadline, "producer did not park");
        std::thread::yield_now();
    }
    assert_eq!(produced.load(Ordering::Acquire), 3);

    // Dropping rx must drain buffered items AND abort the parked producer task immediately.
    item_dropped.store(false, Ordering::Release);
    drop(rx);

    let deadline = fastant::Instant::now() + Duration::from_secs(2);
    while !task_dropped.load(Ordering::Acquire) {
        assert!(
            fastant::Instant::now() < deadline,
            "producer task was not aborted on IoReceiver drop"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        item_dropped.load(Ordering::Acquire),
        "buffered items must be dropped immediately when IoReceiver drops"
    );
}

struct FlagWake(AtomicBool);
impl std::task::Wake for FlagWake {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

#[test]
fn cancelled_woken_producer_relays_wakeup_to_next_waiter() {
    let (tx, rx) = bounded_io_channel::<usize>(1);
    let wake_init = Arc::new(FlagWake(AtomicBool::new(false)));
    let waker_init = Waker::from(Arc::clone(&wake_init));
    let mut cx_init = Context::from_waker(&waker_init);

    let mut f0 = tx.send(10);
    assert_eq!(Pin::new(&mut f0).poll(&mut cx_init), Poll::Ready(Ok(())));
    drop(f0);

    let wake_a = Arc::new(FlagWake(AtomicBool::new(false)));
    let waker_a = Waker::from(Arc::clone(&wake_a));
    let mut cx_a = Context::from_waker(&waker_a);
    let mut fut_a = tx.send(20);
    assert_eq!(Pin::new(&mut fut_a).poll(&mut cx_a), Poll::Pending);

    let wake_b = Arc::new(FlagWake(AtomicBool::new(false)));
    let waker_b = Waker::from(Arc::clone(&wake_b));
    let mut cx_b = Context::from_waker(&waker_b);
    let mut fut_b = tx.send(30);
    assert_eq!(Pin::new(&mut fut_b).poll(&mut cx_b), Poll::Pending);

    // Consuming item 10 pops producer A from producer_waiters and wakes A (leaving [B]).
    assert_eq!(rx.try_recv(), Ok(10));
    assert!(wake_a.0.load(Ordering::Acquire));
    assert!(!wake_b.0.load(Ordering::Acquire));

    // Cancel/drop A before it is polled again: A must relay the freed-slot wakeup to B.
    drop(fut_a);
    assert!(
        wake_b.0.load(Ordering::Acquire),
        "dropping woken-but-unpolled producer A must relay wakeup to queued producer B"
    );
    assert_eq!(Pin::new(&mut fut_b).poll(&mut cx_b), Poll::Ready(Ok(())));
    assert_eq!(rx.try_recv(), Ok(30));
}
