# Architecture — `etcd` (`0.1.6`)

Pure-Lin etcd v3 client over HTTP/2 and gRPC (`lin >= 0.22.0`, Apache-2.0, zero FFI, zero `unsafe`).

## 1. Layered Module DAG (`src/`)

```text
Layer 3 (Coordination & Client):
  src/mutex.lin            Atomic Lease + Txn CAS distributed lock (EtcdMutex)
  src/client.lin           Thread-safe EtcdClient (KV, Txn, Lease, Watch, Auth)
  src/watch.lin            Incremental WatchStream (anti-deadlock P8)
  src/watch_transport.lin  Dedicated H2Conn watch stream framing/cancellation
          │
Layer 2 (Wire Codecs — Pure Sans-IO):
  src/proto.lin            PrefixRangeEnd / PrefixRangeEndInto & facade re-exports
  src/proto_kv_common.lin  ResponseHeader & mvccpb.KeyValue wire helpers
  src/proto_put.lin        KV.Put encode/decode (*Into reusable buffer fast path)
  src/proto_range.lin      KV.Range encode/decode (DecodeRangeResponseSlice)
  src/proto_delete.lin     KV.DeleteRange encode/decode
  src/proto_txn.lin        KV.Txn compare/success/failure codecs
  src/proto_lease.lin      LeaseGrant / LeaseKeepAlive / LeaseRevoke codecs
  src/proto_watch.lin      WatchRequest / WatchResponse / mvccpb.Event codecs
          │
Layer 1 (Validation & Core Types):
  src/endpoint.lin         Endpoint parsing (http://, https://, IPv6 [::1]:port) & config validation
  src/types.lin            EtcdConfig, EtcdLimits, KvPair, WatchEvent, TxnRequest/Response
  src/errors.lin           EtcdErrorKind, EtcdError (gRPC status mapping)
```

External pure-Lin dependencies (`lin.toml`):
- `lin-community/grpc >=0.2.3` (HTTP/2 `H2Conn`, gRPC unary/client-stream framing)
- `lin-community/protobuf >=0.1.5` (bounded `ProtoReader` / wire primitives)
- `lin-community/tls >=0.5.0` (verified TLS 1.3 with ALPN `"h2"` and custom `rootCaPem`)

## 2. Core Contracts & Invariants

1. **Anti-Deadlock Incremental Watch (P8)**:
   - `WatchStream` opens a dedicated `grpc.H2Conn` and drives `SendHeaders(endStream=false)`, `SendData(endStream=false)`, incremental `ReadEvent`, and `DecodeGrpcFrameAt` outside any `EtcdClient` lock.
   - `WatchStream.NextEvent(timeoutMs)` never blocks concurrent `Put`, `Range`, `Txn`, or `Lease` RPCs. Cancellation sends HTTP/2 `RST_STREAM(CANCEL)` and closes the stream idempotently.
2. **Pre-Allocation Resource Budgets (`EtcdLimits`)**:
   - `maxMessageBytes` (default `4 MiB`) and `maxWatchEvents` (default `4096`) are validated before decoding or buffering protobuf frames, returning `EtcdErrorKind.LimitExceeded` on overflow.
3. **Atomic Distributed Mutex (`EtcdMutex`)**:
   - Acquires via `GrantLease` + `KV.Txn` CAS (`create_revision == 0` -> `Put` bound to lease).
   - On contention, immediately revokes the unused lease and returns `.LockHeld` (for `TryLock`) or waits on incremental `Watch` from `revision + 1` (for `Lock(timeoutMs)`).
   - `Unlock()` deletes the lock key and revokes the lease idempotently.
4. **Zero-Allocation Hot Codec Paths**:
   - `EncodePutRequestInto`, `EncodeRangeRequestInto`, `EncodeRangeResponseInto`, `PrefixRangeEndInto`, and `DecodeRangeResponseSlice` reuse caller buffers (`0 B / 0 allocs` on `BenchEncodePutReqInto` and `BenchPrefixRangeEndInto`).

## 3. Failure & Degradation Behavior

| Failure Mode | Contract & Error Surface |
| :--- | :--- |
| Malformed endpoint, non-positive timeout/limits | Fail closed before network I/O (`EtcdErrorKind.InvalidConfig`) |
| Oversized gRPC/protobuf frame or excessive watch event count | Rejected prior to allocation (`EtcdErrorKind.LimitExceeded`) |
| TLS certificate mismatch or missing ALPN `"h2"` | Strict verification by default; connection aborted (`EtcdErrorKind.Tls`) |
| Lease `KeepAliveOnce` returning `TTL <= 0` | Mapped directly to `EtcdErrorKind.LeaseExpired` |
| Contended `EtcdMutex.TryLock()` | Unused lease revoked immediately; returns `EtcdErrorKind.LockHeld` |
| Watch idle timeout (`NextEvent(timeoutMs)`) | Returns `.Ok(.None)` without tearing down the stream |

## 4. Non-Goals & Known Boundaries

- Single-endpoint direct connection only (no multi-endpoint automatic failover or client-side load balancing).
- No automatic background JWT token renewal or etcd cluster/member administrative RPCs (`MemberAdd`/`Defragment`/`Snapshot`).
- Mutual TLS (mTLS client certificates) is not yet exposed on `EtcdConfig`.
- Requires `BuildTarget.HAS_NET` for `EtcdClient` / `WatchStream` networking; protobuf codecs remain pure Sans-IO.
