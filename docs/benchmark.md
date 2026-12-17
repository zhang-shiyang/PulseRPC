# PulseRPC 性能压测报告（PulseNet vs Muduo 双后端对比）

本文记录 `PulseRPC` 在完整 RPC 协议栈（强类型参数打包 → JSON 序列化 → LV 帧编码 → TCP 往返 → 帧解码与合法性校验 → `Dispatcher` 分发 → 服务端 `ThreadPool` 执行 → 响应回传 → `CallManager` RID 匹配唤醒）下的多线程基准压测结果，并对 **自研 `PulseNet`** 与 **原生 `Muduo`** 两个网络后端进行同口径对比。

---

## 一、测试环境与编译选项

- **运行环境**：WSL 2 `Ubuntu 22.04.5 LTS`（Linux 6.18.33.2-microsoft-standard-WSL2 x86_64）
- **编译器与构建**：`g++ 11.4.0`，`CMake 3.22.1`，`-DCMAKE_BUILD_TYPE=Release`（`-O3 -DNDEBUG`）
- **依赖版本**：`JsonCpp 1.9.5`、`PulseNet`（同仓静态库）、`Muduo`（Release 静态库）
- **日志配置**：压测程序自动关闭两端的 `INFO/DEBUG` 日志（仅保留 `ERROR`），避免 `stdout` 成为 I/O 瓶颈；开启 `TCP_NODELAY`。

---

## 二、复现命令

```bash
cd pulserpc
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --target rpc_bench_pulsenet rpc_bench_muduo -j

# 场景 1：4 客户端线程 × 2500 请求 = 10,000 次完整 RPC（服务端 IO=2, Worker=4）
./build/rpc_bench_muduo    4 2500 2 4
./build/rpc_bench_pulsenet 4 2500 2 4

# 场景 2：8 客户端线程 × 2500 请求 = 20,000 次完整 RPC（服务端 IO=4, Worker=4）
./build/rpc_bench_muduo    8 2500 4 4
./build/rpc_bench_pulsenet 8 2500 4 4
```

---

## 三、双后端同口径实测数据

| 测试场景（客户端线程 × 请求数 / IO / Worker） | 传输后端 | 总请求 / 成功 | 失败数 | 总耗时 | 吞吐量 (QPS) | 平均延迟 | P50 延迟 | P95 延迟 | P99 延迟 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **4 并发（10,000 次 RPC）** IO=2, Worker=4 | **Muduo** | 10,000 / 10,000 | 0 | 0.85 s | 11,718.96 QPS | 0.32 ms | 0.31 ms | 0.41 ms | 0.52 ms |
| **4 并发（10,000 次 RPC）** IO=2, Worker=4 | **PulseNet** | 10,000 / 10,000 | 0 | 0.82 s | **12,248.52 QPS (+4.5%)** | 0.32 ms | **0.30 ms** | 0.42 ms | 0.53 ms |
| **8 并发（20,000 次 RPC）** IO=4, Worker=4 | **Muduo** | 20,000 / 20,000 | 0 | 1.19 s | 16,856.98 QPS | 0.45 ms | 0.41 ms | 0.63 ms | 1.52 ms |
| **8 并发（20,000 次 RPC）** IO=4, Worker=4 | **PulseNet** | 20,000 / 20,000 | 0 | 1.14 s | **17,592.24 QPS (+4.4%)** | **0.44 ms** | 0.41 ms | **0.61 ms** | **1.48 ms** |

---

## 四、结论与瓶颈分析

1. **`PulseNet` vs `Muduo` 表现**：在完全相同的上层 RPC 协议栈和并发参数下，自研 `PulseNet` 在 4 并发和 8 并发下吞吐均小幅领先原生 `Muduo` 约 **4.4% ~ 4.5%**，P99 延迟亦略优（`1.48ms` vs `1.52ms`）。主要得益于 `PulseNet` 的 **`Connection::Send` 发送快路径**（写缓冲为空时直接尝试非阻塞发送，省去一次 `EPOLLOUT` 往返）以及 **`readv` 分散读** 与 `TCP_NODELAY`。
2. **当前端到端瓶颈所在**：底层 `PulseNet` 裸包 64 并发同步 RTT 可达 **9.27 万 QPS**，而完整 RPC 在 8 并发下为 **1.76 万 QPS**。两者差距主要来自当前应用层的 **JsonCpp 文本序列化/反序列化** 与同步单请求 RTT 模型的线程上下文切换。若后续扩展二进制序列化（如 Protobuf）或客户端异步 Pipeline 批处理，端到端吞吐还可再提升数倍。
