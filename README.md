> **English** | [简体中文](README.zh-CN.md)

# PulseRPC

[![PulseRPC CI](https://github.com/zhang-shiyang/PulseRPC/actions/workflows/ci.yml/badge.svg)](https://github.com/zhang-shiyang/PulseRPC/actions/workflows/ci.yml)
![C++11](https://img.shields.io/badge/C++-11-00599C?style=flat-square&logo=cplusplus&logoColor=white)
![Transport](https://img.shields.io/badge/Transport-PulseNet%20%7C%20Muduo-2EA44F?style=flat-square)
![Protocol](https://img.shields.io/badge/Protocol-LV%20Framing%20%2B%20JSON-F59E0B?style=flat-square)
![Build](https://img.shields.io/badge/CMake-3.14+-064F8C?style=flat-square&logo=cmake&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-blue?style=flat-square)

**PulseRPC** is a **C++11 distributed RPC & service governance framework** for high-concurrency Linux microservices. Together with **[`PulseNet`](https://github.com/zhang-shiyang/PulseNet)** (Reactor network engine), the built-in **`PulseConfig`** distributed configuration center, and **[`PulseOJ`](https://github.com/zhang-shiyang/PulseOJ)** (distributed online judge), it forms the **Pulse Microservice Infrastructure Stack (`PulseNet` → `PulseRPC & PulseConfig` → `PulseOJ`)**.

PulseRPC decouples its transport layer to support **one-flag switching between `PulseNet` (default, zero Muduo dependency) and native `Muduo`**, providing strongly typed C++11 template RPCs, millisecond timeouts with zero-leak disconnect cleanup, decoupled I/O and worker thread pools, pluggable load balancing, automatic failover, Pub/Sub, and a full **Web-UI `PulseConfig` center**.

> **Deep-Dive Docs (ZH)**: [Architecture](docs/architecture.md) · [Bugfix Postmortem](docs/bugfix-log.md) · [5-Stage Changelog](docs/changelog.md) · [Benchmark Report](docs/benchmark.md)

---

## Key Features

- **Pluggable Dual Transport (`PulseNet` / `Muduo`)**: Switch via `-DRPC_TRANSPORT=pulsenet|muduo` with zero business code changes. With `PulseNet`, throughput outperforms native Muduo by **+4.4% ~ +4.5%** under identical benchmark configurations.
- **3 Call Modes + C++11 Strongly Typed Templates**:
  - Synchronous blocking, `std::future` async, and callback async over multiplexed persistent connections keyed by unique `rid`.
  - `typed_rpc.hpp` (`FunctionTraits` + `JsonCodec<T>` + `IndexSeq`) enables one-line registration (`server.registerTypedMethod("Add", [](int a, int b){ return a + b; })`) and one-line typed invocation (`client.callTyped("Add", sum, 11, 22)`) with automatic parameter validation.
- **Reliable Concurrency & Wire Safety**:
  - **Millisecond Timeouts & Zero-Leak Disconnect**: `CallManager` wakes pending callers immediately on timeout or `SIGKILL` disconnect (`pendingCallCount() == 0`).
  - **Decoupled I/O & Worker Pools**: Configure `io_threads` and `worker_threads` independently so slow RPC handlers never block the Reactor loop.
  - **Safe LV Framing**: `| 4B total_len | 4B mtype | 4B idlen | rid | JSON body |` with strict 1MB frame cap and malformed-packet rejection.
- **Service Governance & Pub/Sub**:
  - `RegistryServer` (registration, discovery, disconnect eviction, live online/offline push).
  - `LoadBalancer` strategies: **RoundRobin / Random / ConsistentHash (64 virtual nodes)** with network-only smart failover retries.
  - `TopicServer` for topic creation, subscriptions, broadcast push, and disconnect cleanup.
- **Built-In Showcase App: `PulseConfig`**:
  - End-to-end distributed config center supporting **monotonic versioning, CAS optimistic locking, audit history & one-click rollback, atomic persistence (`.tmp` + `rename`), local cache fallback, Pub/Sub millisecond hot push, and an interactive Web Console (`http://localhost:8085`)**.

---

## Benchmarks (`PulseNet` vs `Muduo`)

Environment: WSL 2 Ubuntu 22.04, `g++ 11.4.0` Release, `TCP_NODELAY` enabled. Full report in [docs/benchmark.md](docs/benchmark.md).

| Concurrency (Clients × Reqs / IO / Worker) | Backend | Completed | Elapsed | Throughput (QPS) | Avg | P50 | P95 | P99 |
|---|---|---|---|---:|---:|---:|---:|---:|
| `4 × 2500` (IO=2, Worker=4) | **Muduo** | 10,000 / 10,000 | 0.85 s | 11,718.96 QPS | 0.32 ms | 0.31 ms | 0.41 ms | 0.52 ms |
| `4 × 2500` (IO=2, Worker=4) | **PulseNet** | 10,000 / 10,000 | 0.82 s | **12,248.52 QPS (+4.5%)** | 0.32 ms | **0.30 ms** | 0.42 ms | 0.53 ms |
| `8 × 2500` (IO=4, Worker=4) | **Muduo** | 20,000 / 20,000 | 1.19 s | 16,856.98 QPS | 0.45 ms | 0.41 ms | 0.63 ms | 1.52 ms |
| `8 × 2500` (IO=4, Worker=4) | **PulseNet** | 20,000 / 20,000 | 1.14 s | **17,592.24 QPS (+4.4%)** | **0.44 ms** | 0.41 ms | **0.61 ms** | **1.48 ms** |

---

## Quick Start

```bash
git clone https://github.com/zhang-shiyang/PulseRPC.git
cd PulseRPC
sudo apt update && sudo apt install -y g++ cmake make pkg-config libjsoncpp-dev

# Reuses sibling ../PulseNet or automatically fetches PulseNet v1.0.0 via CMake FetchContent
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j

# Run all integration & audit test suites
./build/security_audit_test
./build/phase2_test
./build/phase3_test
./build/config_center_test

# Launch PulseConfig interactive Web Console (http://localhost:8085)
./apps/config_center/start_demo.sh
```

### Minimal Typed RPC Example

```cpp
// Server
#include "rpc/server/servers.hpp"
int main() {
    rpc::server::RpcServer server(rpc::Address("127.0.0.1", 9090), false, rpc::Address(), 2, 4);
    server.registerTypedMethod("Add", [](int a, int b) { return a + b; });
    server.start();
}
```

```cpp
// Client
#include "rpc/client/clients.hpp"
int main() {
    rpc::client::RpcClient client(false, "127.0.0.1", 9090);
    client.setTimeout(2000);
    int sum = 0;
    if (client.callTyped("Add", sum, 11, 22)) {
        ILOG("Add result: %d", sum);
    }
}
```

---

## License

[MIT License](LICENSE)
