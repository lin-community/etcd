# Roadmap — `etcd`

Target ecosystem tier: **Tier 2 Infrastructure Client** (Pure-Lin etcd v3 client over HTTP/2 + gRPC).

## Maturity Tiers & Exit Criteria

| Stage | Target Grade | Exit Criteria |
| :--- | :---: | :--- |
| **Stage 1 (Current `0.1.6`)** | **A** | Zero-FFI / zero-`unsafe` KV, Lease, Txn, incremental `WatchStream` (P8), `EtcdMutex`, TLS 1.3 ALPN `"h2"`, `*Into` zero-alloc codec fast paths, clean `lin fmt --check`, `lin check --deny-warnings --include-tests`, `lin test --no-cache` (`def`, `--opt speed`, `--race`), `lin semver-check`, and Tier 2 docs suite. |
| **Stage 2 (`0.2.x` Hardening)** | **A+** | Mutual TLS (client cert/key in `EtcdConfig`), multi-endpoint failover & round-robin balancer, background `KeepAlive` session helper with explicit cancellation, and live integration test matrix against a real `etcd` v3.5 server. |
| **Stage 3 (`0.3.x` Production)** | **S** | Automatic Auth JWT token refresh, Watch automatic reconnect with `startRevision` resume and compaction (`compactRevision`) handling, Election/Concurrency recipe helpers, and sustained multi-hour Linux soak under connection churn. |

## Prerequisites & Upstream Dependencies

- `lin-community/grpc >=0.2.3` (HTTP/2 multiplexing, `H2Conn` framing, trailer handling)
- `lin-community/protobuf >=0.1.5` (bounded wire decoding)
- `lin-community/tls >=0.5.0` (TLS 1.3 root CA verification and future mTLS client certificates)

## Tracked Work Items

1. **Client-Certificate mTLS (`EtcdConfig`)**: Expose `clientCertPem` / `clientKeyPem` forwarding directly into `tls` client handshake while preserving fail-closed validation.
2. **Multi-Endpoint Failover**: Accept `endpoints: List[String]` with health-aware endpoint rotation on transient `.Network`/`.Unavailable` failures while preserving idempotency boundaries for non-retryable writes.
3. **Resumable Watch Helper**: Optional wrapper around `WatchStream` that tracks `lastRevision`, reconnects on stream reset, and surfaces `compactRevision` explicitly rather than silently skipping events.
4. **Live Interop & Soak Gate**: CI/manual harness verifying wire compatibility against upstream `etcd v3.5` (KV, Txn CAS, Lease expiry, Watch compaction, Mutex contention).
