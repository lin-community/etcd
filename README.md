# etcd

English | [简体中文](README.zh-CN.md)

Pure-Lin etcd v3 client over HTTP/2 and gRPC for the [Lin](https://github.com/linlang-dev/lin) programming language.

Built on `lin-community/grpc`, `lin-community/protobuf`, and `lin-community/tls` with zero FFI, zero `unsafe`, strict TLS 1.3 certificate verification by default, pre-allocation message budgets (`EtcdLimits`), non-blocking incremental `WatchStream` directly on `H2Conn` (anti-deadlock P8), and an atomic Lease + `Txn` CAS distributed `EtcdMutex`.

## Features

- **Sans-IO etcd v3 Protobuf Core**: Wire-compatible binary codecs for `KV` (`Range`, `Put`, `DeleteRange`, `Txn`), `Lease` (`LeaseGrant`, `LeaseKeepAlive`, `LeaseRevoke`), `Watch` (`WatchRequest`, `WatchResponse`, `mvccpb.Event`), and `PrefixRangeEnd` (including all-`0xFF` and empty-prefix sentinel handling).
- **KV & Atomic Transactions (`EtcdClient`)**: `Put`, `PutWithLease`, `PutBytes`, `Get`, `Range`, `PrefixRange`, `PrefixRangeBytes`, `Delete`, `DeleteBytes`, and `Txn` (CAS compare on `Version`, `CreateRevision`, `ModRevision`, `Value`, or `Lease`) over `GrpcClient.Unary`.
- **Lease Management**: `GrantLease` and `RevokeLease` via `GrpcClient.Unary`; `KeepAliveOnce` via `GrpcClient.ClientStream` (returns `EtcdErrorKind.LeaseExpired` when server responds with `TTL <= 0`).
- **Incremental `WatchStream` (Anti-Deadlock P8)**: Built directly on exported `grpc.H2Conn` (`SendHeaders(endStream=false)` + `SendData(endStream=false)` + incremental `ReadEvent` + `DecodeGrpcFrameAt`, cancelled via `SendRstStream(.Cancel)`). Never calls `GrpcClient.ServerStream` / `ServerStreamFull`. `WatchStream.NextEvent(timeoutMs)` runs completely outside the client-level lock so blocking watches never starve concurrent Unary or Lease RPCs.
- **Atomic Distributed Lock (`EtcdMutex`)**: Acquires locks atomically via `GrantLease` + `Txn` CAS (`create_revision == 0` -> `Put` bound to lease); revokes unused leases on contention (`.LockHeld`); `Lock(timeoutMs)` waits via incremental Watch from `revision + 1`; `Unlock()` deletes the key and revokes the lease.
- **Transport Security & Auth**: Supports plaintext `h2c` (`http://...`) and verified TLS 1.3 with mandatory ALPN `"h2"` (`https://...` or `tlsEnabled = true`, custom `rootCaPem`, `serverName`), plus optional `authorization` metadata headers (`authToken`).
- **Pre-Allocation Budgets & Structured Errors**: `EtcdLimits` (`maxMessageBytes = 4 MiB`, `maxWatchEvents = 4096`) enforced before decoding or buffering; all APIs return structured `EtcdError { kind: EtcdErrorKind; message: String; grpcStatus: I64 }`.

## Installation

```toml
[dependencies]
"lin-community/etcd" = ">=0.1.2"
```

```bash
lin fetch .
```

## Quick Start

```lin
import etcd

pub fun Main() -> I64 {
	var cfg = etcd.EtcdConfig.ForEndpoint("http://127.0.0.1:2379")
	cfg.timeoutMs = 5000
	// Optional: cfg.authToken = "Bearer <token>"
	// For TLS:  cfg.endpoint = "https://etcd.internal:2379"; cfg.rootCaPem = caPem

	let client = match etcd.EtcdClient.Connect(cfg) {
		.Ok(c) => c
		.Err(e) => {
			Println("connect failed: " + e.Format())
			return 1
		}
	}
	defer {
		client.Close()
	}

	// KV Put / Get / PrefixRange
	_ = client.Put("app/config/mode", "production")
	if let .Ok(.Some(kv)) = client.Get("app/config/mode") {
		Println(kv.KeyString() + " = " + kv.ValueString())
	}

	// Incremental WatchStream (never blocks concurrent Unary/Lease RPCs)
	let watch = match client.WatchPrefix("app/config/") {
		.Ok(w) => w
		.Err(e) => {
			Println("watch failed: " + e.Format())
			return 1
		}
	}
	_ = client.Put("app/config/mode", "canary")
	if let .Ok(.Some(ev)) = watch.NextEvent(1000) {
		Println("watch event: " + ev.kv.KeyString() + " -> " + ev.kv.ValueString())
	}
	watch.Cancel()

	// Atomic distributed lock (Lease + Txn CAS)
	if let .Ok(mu) = etcd.EtcdMutex.New(client, "/locks/deploy", 15) {
		if let .Ok(_) = mu.TryLock() {
			Println("lock acquired, lease=" + mu.LeaseId().ToString())
			_ = mu.Unlock()
		}
	}
	0
}
```

## API Overview

| Type / Function | Description |
| :--- | :--- |
| `EtcdErrorKind` | `InvalidConfig`, `RpcError`, `NotFound`, `LockHeld`, `LeaseExpired`, `LimitExceeded`, `Timeout`, `Network`, `Tls` |
| `EtcdError` | Structured error (`kind`, `message`, `grpcStatus`) implementing `ToString` |
| `EtcdLimits` | `maxMessageBytes: I64 = 4194304`, `maxWatchEvents: I64 = 4096` |
| `EtcdConfig` | Endpoint, timeouts, TLS (`tlsEnabled`, `rootCaPem`, `serverName`), `authToken`, `limits` |
| `KvPair` | Key-value record (`key`, `value`, `createRevision`, `modRevision`, `version`, `lease`) |
| `WatchEvent` | Incremental mutation (`eventType`, `kv`, `prevKv`, `watchId`, `header`) |
| `WatchStream` | `NextEvent(timeoutMs: I64) -> ?WatchEvent ! EtcdError`, `Cancel()`, `Close()`, `WatchId()`, `IsClosed()` |
| `EtcdClient` | `Connect`, `Put`, `PutWithLease`, `PutBytes`, `Get`, `Range`, `Delete`, `DeleteBytes`, `PrefixRange`, `PrefixRangeBytes`, `Txn`, `GrantLease`, `KeepAliveOnce`, `RevokeLease`, `Watch`, `WatchBytes`, `WatchPrefix`, `Close`, `IsClosed` |
| `EtcdMutex` | `New`, `NewWithOwner`, `TryLock`, `Lock(timeoutMs)`, `Unlock`, `LeaseId`, `IsHeld`, `Key` |
| `PrefixRangeEnd` | Computes etcd v3 exclusive range end for binary/UTF-8 prefixes (handles all-`0xFF` & empty) |

## Performance Baselines

Measured with `lin bench . --samples 5 --time 200ms` on `Lin 0.20.2` (`aarch64-macos`):

| Benchmark | Median | Mean | B/op | allocs/op |
| :--- | ---: | ---: | ---: | ---: |
| `BenchEncodePutReq` | 5.6 us | 6.9 us | 345 B | 7 |
| `BenchDecodeRangeResp` | 28.6 us | 29.8 us | 1.2 KB | 26 |
| `BenchPrefixRangeEnd` | 1.5 us | 1.5 us | 64 B | 2 |
| `BenchLoopbackPutGet` | 750.4 us | 830.3 us | 50.2 KB | 381 |

## Known Limitations

- Single-endpoint direct connection in `0.1.0` (no multi-endpoint automatic failover or client-side load balancing).
- Does not include automatic background Auth JWT token renewal or cluster/member administrative RPCs.
- Mutual TLS (mTLS client certificates) is not yet exposed by the underlying `lin-community/tls 0.2.1` client config.

## License

Apache-2.0
