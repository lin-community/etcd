# etcd

[English](README.md) | 简体中文

面向 [Lin](https://github.com/linlang-dev/lin) 编程语言的纯 Lin etcd v3 gRPC/HTTP2 客户端。

基于纯 Lin 注册表依赖 `lin-community/grpc`、`lin-community/protobuf` 与 `lin-community/tls` 实现，零 FFI、零 `unsafe`，默认严格校验 TLS 1.3 证书与主机名，内置分配前预算限制（`EtcdLimits`）、直接构建在 `H2Conn` 上的防死锁长连增量 `WatchStream`（P8）以及基于 Lease + `Txn` CAS 的分布式原子锁 `EtcdMutex`。

## 核心特性

- **Sans-IO etcd v3 Protobuf 协议核**：完整二进制线协议编解码，覆盖 `KV`（`Range`/`Put`/`DeleteRange`/`Txn`）、`Lease`（`LeaseGrant`/`LeaseKeepAlive`/`LeaseRevoke`）、`Watch`（`WatchRequest`/`WatchResponse`/`mvccpb.Event`）及 `PrefixRangeEnd`（含空前缀与全 `0xFF` 边界哨兵 `[0x00]`）。
- **KV 与原子事务（`EtcdClient`）**：`Put`、`PutWithLease`、`PutBytes`、`Get`、`Range`、`PrefixRange`、`PrefixRangeBytes`、`Delete`、`DeleteBytes`、`Txn`（支持 `Version`/`CreateRevision`/`ModRevision`/`Value`/`Lease` 条件比较），均通过 `GrpcClient.Unary` 执行。
- **Lease 租约管理**：`GrantLease` 与 `RevokeLease` 走 `GrpcClient.Unary`；`KeepAliveOnce` 走 `GrpcClient.ClientStream`（服务端返回 `TTL <= 0` 时返回 `EtcdErrorKind.LeaseExpired`）。
- **防死锁长连增量 `WatchStream`（P8）**：直接基于导出的 `grpc.H2Conn` 实现（`SendHeaders(endStream=false)` + `SendData(endStream=false)` + 增量 `ReadEvent` + `DecodeGrpcFrameAt`，取消时发送 `SendRstStream(.Cancel)`），绝不调用会阻塞等待 `END_STREAM` 的 `ServerStream`/`ServerStreamFull`。`WatchStream.NextEvent(timeoutMs)` 完全在客户端级锁外运行，阻塞等待 Watch 事件时不会阻塞并发 Unary/Lease RPC。
- **原子分布式锁（`EtcdMutex`）**：严格采用 `GrantLease` + `Txn` CAS（`create_revision == 0` -> 绑定 lease 执行 `Put`）单次原子事务加锁，竞争失败自动撤销临时租约并返回 `.LockHeld`；`Lock(timeoutMs)` 通过 `startRevision = revision + 1` 的增量 Watch 监听解锁事件；`Unlock()` 删除锁键并撤销租约。
- **传输安全与认证**：支持明文 `h2c`（`http://...`）与严格校验证书/主机名及强制 ALPN `"h2"` 的 TLS 1.3（`https://...` 或 `tlsEnabled = true`，支持自定义 `rootCaPem` 与 `serverName`），并支持可选 `authorization` 元数据头（`authToken`）。
- **分配前预算与结构化错误**：在解码与缓冲前强制校验 `EtcdLimits`（默认 `maxMessageBytes = 4 MiB`、`maxWatchEvents = 4096`），全部接口返回结构化 `EtcdError`。

## 安装

```toml
[dependencies]
"lin-community/etcd" = ">=0.1.6"
```

```bash
lin fetch .
```

## 快速上手

```lin
import etcd

pub fun Main() -> I64 {
	var cfg = etcd.EtcdConfig.ForEndpoint("http://127.0.0.1:2379")
	cfg.timeoutMs = 5000
	// 可选认证头：cfg.authToken = "Bearer <token>"
	// 开启 TLS：  cfg.endpoint = "https://etcd.internal:2379"; cfg.rootCaPem = caPem

	let client = match etcd.EtcdClient.Connect(cfg) {
		.Ok(c) => c
		.Err(e) => {
			Println("连接失败: " + e.Format())
			return 1
		}
	}
	defer {
		client.Close()
	}

	// KV 读写与前缀查询
	_ = client.Put("app/config/mode", "production")
	if let .Ok(.Some(kv)) = client.Get("app/config/mode") {
		Println(kv.KeyString() + " = " + kv.ValueString())
	}

	// 长连增量 WatchStream（与并发 Unary/Lease 互不阻塞）
	let watch = match client.WatchPrefix("app/config/") {
		.Ok(w) => w
		.Err(e) => {
			Println("创建 Watch 失败: " + e.Format())
			return 1
		}
	}
	_ = client.Put("app/config/mode", "canary")
	if let .Ok(.Some(ev)) = watch.NextEvent(1000) {
		Println("收到事件: " + ev.kv.KeyString() + " -> " + ev.kv.ValueString())
	}
	watch.Cancel()

	// 基于 Lease + Txn CAS 的分布式原子锁
	if let .Ok(mu) = etcd.EtcdMutex.New(client, "/locks/deploy", 15) {
		if let .Ok(_) = mu.TryLock() {
			Println("加锁成功，lease=" + mu.LeaseId().ToString())
			_ = mu.Unlock()
		}
	}
	0
}
```

## API 概览

| 类型 / 函数 | 说明 |
| :--- | :--- |
| `EtcdErrorKind` | `InvalidConfig`、`RpcError`、`NotFound`、`LockHeld`、`LeaseExpired`、`LimitExceeded`、`Timeout`、`Network`、`Tls` |
| `EtcdError` | 结构化错误（`kind`、`message`、`grpcStatus`），实现 `ToString` |
| `EtcdLimits` | `maxMessageBytes: I64 = 4194304`、`maxWatchEvents: I64 = 4096` |
| `EtcdConfig` | 节点地址、超时、TLS（`tlsEnabled`/`rootCaPem`/`serverName`）、`authToken`、`limits` |
| `KvPair` | 键值记录（`key`、`value`、`createRevision`、`modRevision`、`version`、`lease`） |
| `WatchEvent` | 增量变更事件（`eventType`、`kv`、`prevKv`、`watchId`、`header`） |
| `WatchStream` | `NextEvent(timeoutMs: I64) -> ?WatchEvent ! EtcdError`、`Cancel()`、`Close()`、`WatchId()`、`IsClosed()` |
| `EtcdClient` | `Connect`、`Put`、`PutWithLease`、`PutBytes`、`Get`、`Range`、`Delete`、`DeleteBytes`、`PrefixRange`、`PrefixRangeBytes`、`Txn`、`GrantLease`、`KeepAliveOnce`、`RevokeLease`、`Watch`、`WatchBytes`、`WatchPrefix`、`Close`、`IsClosed` |
| `EtcdMutex` | `New`、`NewWithOwner`、`TryLock`、`Lock(timeoutMs)`、`Unlock`、`LeaseId`、`IsHeld`、`Key` |
| `PrefixRangeEnd` / `PrefixRangeEndInto` | 计算 etcd v3 前缀查询排他上界 `range_end`（正确处理空前缀与全 `0xFF` 边界；`*Into` 零分配） |
| `*Into` / `DecodeRangeResponseSlice` | 零分配可复用 Protobuf 编码器（`EncodePutRequestInto`、`EncodeRangeRequestInto`、`EncodeRangeResponseInto`）与直接切片解码器（`DecodeRangeResponseSlice`） |

## 性能基准（`Lin 0.22.0`，Apple Silicon `aarch64-macos`，`--opt speed --samples 3 --time 100ms`）

实跑 `lin bench --opt speed --time 100ms --samples 3 --compare pre_opt .`（`0.1.5` 基线 vs `0.1.6`）：

| 基准用例 | `0.1.5` 基线 | `0.1.6` | 变化 | 每次分配（`0.1.5` → `0.1.6`） |
| :--- | ---: | ---: | ---: | :--- |
| `BenchEncodePutReqInto`（复用 `List[U8]`） | `192.9 ns` | **`165.8 ns`** | **`-14.0%`** | `0 B / 0` → **`0 B / 0`** |
| `BenchDecodeRangeResp`（4 条 KV） | `3.2 us` | **`2.9 us`** | **`-9.0%`** | `878 B / 18` → **`882 B / 18`** |
| `BenchEncodePutReq` | `444.8 ns` | **`419.3 ns`** | **`-5.7%`** | `126 B / 2` → **`125 B / 2`** |
| `BenchPrefixRangeEndInto`（复用 `List[U8]`） | `46.6 ns` | **`44.9 ns`** | **`-3.7%`** | `0 B / 0` → **`0 B / 0`** |
| `BenchPrefixRangeEnd` | `234.9 ns` | `237.8 ns` | `+1.2%` | `64 B / 2` → `64 B / 2` |
| `BenchLoopbackPutGet`（HTTP/2 + gRPC 回环） | `115.0 us` | `116.5 us` | `+1.3%` | `11.2 KB / 208` → **`10.4 KB / 193`** |

## 已知限制（Known Limitations）

- 当前仅支持单 endpoint 直连，不含多节点自动故障转移与客户端负载均衡。
- 不含后台 Auth JWT 令牌自动续期以及 Cluster/Maintenance 管理类 RPC 全集。
- `EtcdConfig` 暂未暴露双向 mTLS 客户端证书配置。

## 许可证

Apache-2.0
