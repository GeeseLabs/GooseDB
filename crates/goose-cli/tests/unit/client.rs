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

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use api::client::*;
use goose_cli::test_utils as api;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;

#[test]
fn remote_catalog_cache_times_out_applies_backoff_and_resets() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let listener = runtime
        .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let attempts = Arc::new(AtomicUsize::new(0));
    let respond_ok = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let server_attempts = attempts.clone();
    let server_respond_ok = respond_ok.clone();
    runtime.spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            server_attempts.fetch_add(1, Ordering::SeqCst);
            let ok = server_respond_ok.load(Ordering::SeqCst);
            tokio::spawn(async move {
                let mut buf = [0u8; 512];
                let _ = stream.read(&mut buf).await;
                if ok {
                    let body = r#"{"catalogs":{"c1":{}},"tables":[{"name":"c1.orders","schema_fields":[{"name":"id"}]}]}"#;
                    let reply = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = stream.write_all(reply.as_bytes()).await;
                } else {
                    std::future::pending::<()>().await;
                }
            });
        }
    });

    let remote = Remote::from_endpoint_and_token(&format!("http://{addr}"), None).unwrap();
    let cache = RemoteCatalogCache::with_timeout(
        remote,
        runtime.handle(),
        std::time::Duration::from_millis(80),
    );

    let t0 = goose_ir::GlobalContext::isolated()
        .unix_micros(1_000_000)
        .build();
    {
        let _ctx = t0.enter();
        assert!(cache.snapshot().tables.is_empty());
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
    }

    // Within the 5s backoff window, repeated Tab completion does not hit the server.
    let t1 = goose_ir::GlobalContext::isolated()
        .unix_micros(3_000_000)
        .build();
    {
        let _ctx = t1.enter();
        assert!(cache.snapshot().tables.is_empty());
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
    }

    respond_ok.store(true, Ordering::SeqCst);
    // Past the 5s backoff window, the next snapshot refreshes automatically.
    let t2 = goose_ir::GlobalContext::isolated()
        .unix_micros(6_500_000)
        .build();
    {
        let _ctx = t2.enter();
        let snap = cache.snapshot();
        assert_eq!(snap.tables, ["c1.orders"]);
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        // Subsequent calls hit the warm cache without issuing a request.
        assert_eq!(cache.snapshot().tables, ["c1.orders"]);
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
    }

    cache.reset();
    let _ctx = t2.enter();
    assert_eq!(cache.snapshot().tables, ["c1.orders"]);
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
}
