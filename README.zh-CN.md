> [English](README.md) | **简体中文**

# PulseRPC

[![PulseRPC CI](https://github.com/zhang-shiyang/PulseRPC/actions/workflows/ci.yml/badge.svg)](https://github.com/zhang-shiyang/PulseRPC/actions/workflows/ci.yml)
![C++11](https://img.shields.io/badge/C++-11-00599C?style=flat-square&logo=cplusplus&logoColor=white)
![Transport](https://img.shields.io/badge/Transport-PulseNet%20%7C%20Muduo-2EA44F?style=flat-square)
![Protocol](https://img.shields.io/badge/Protocol-LV%20Framing%20%2B%20JSON-F59E0B?style=flat-square)
![Build](https://img.shields.io/badge/CMake-3.14+-064F8C?style=flat-square&logo=cmake&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-blue?style=flat-square)

**PulseRPC** 是一个面向 Linux 高并发微服务场景的 **C++11 分布式 RPC 与服务治理框架**，与底层自研 Reactor 网络引擎 **[`PulseNet`](https://github.com/zhang-shiyang/PulseNet)**、内置分布式配置中心 **`PulseConfig`** 及上层分布式在线判题系统 **[`PulseOJ`](https://github.com/zhang-shiyang/PulseOJ)** 共同构成 **Pulse 微服务基础设施套件（`PulseNet` → `PulseRPC & PulseConfig` → `PulseOJ`）**。

框架通过抽象传输层实现 **`PulseNet`（默认，零第三方网络依赖）与原生 `Muduo` 双网络后端一键切换**，内置强类型 C++11 模板调用、毫秒级超时与断连零泄漏清理、I/O 与业务线程池解耦、多策略负载均衡、故障自动重试、发布订阅（Pub/Sub），并基于全套能力落地了带 **Web 可视化控制台与实时热生效业务沙盒** 的 `PulseConfig` 分布式配置中心。

> **深度文档导航**：[架构与流程图](docs/architecture.md) · [核心 Bug 复盘](docs/bugfix-log.md) · [5 阶段演进留痕](docs/changelog.md) · [性能压测报告](docs/benchmark.md)

---

## 核心特性

- **双网络后端无缝切换（`PulseNet` / `Muduo`）**：基于 `BaseBuffer / BaseConnection / BaseServer / BaseClient` 抽象接口解耦传输层，通过 `-DRPC_TRANSPORT=pulsenet|muduo` 零业务侵入切换；接入自研 `PulseNet` 后无需外部编译 Muduo，且同口径压测吞吐反超原生 Muduo **+4.4% ~ +4.5%**。
- **三种调用风格 + C++11 强类型模板封装**：
  - 原生支持**同步阻塞 / `std::future` 异步 / 回调异步**三种调用模式，单条长连接基于唯一 `rid` 多路复用并发请求；
  - 内置 `typed_rpc.hpp`（`FunctionTraits` + `JsonCodec<T>` + `IndexSeq`），服务端支持 `server.registerTypedMethod("Add", [](int a, int b){ return a + b; })` 一行注册，客户端 `client.callTyped("Add", sum, 11, 22)` 一行强类型调用，自动生成服务端参数校验。
- **高可靠通信与并发架构**：
  - **超时控制与断连零泄漏**：`CallManager` 内置独立超时监控线程（空闲条件变量休眠零 CPU）与 `onConnClosed` 断连批量唤醒，服务端卡死或进程被 `SIGKILL` 强杀后毫秒级返回 `RCODE_TIMEOUT` / `RCODE_DISCONNECTED`，实测 `pendingCallCount() == 0`；
  - **I/O 与业务线程池解耦**：`RpcServer` 支持独立配置 `io_threads`（多线程 Reactor）与 `worker_threads`（业务线程池），避免慢请求阻塞网络事件循环；
  - **安全帧编解码**：自定义 LV 长度前缀协议（`| 4B total_len | 4B mtype | 4B idlen | rid | JSON body |`），严格校验帧长上限（1MB）、负数/越界 `idlen` 及消息字段合法性，拦截畸形包。
- **服务治理与发布订阅**：
  - **注册中心（`RegistryServer`）**：支持服务注册、发现、断连自动下线与上下线实时推送；
  - **多策略负载均衡 + 智能故障转移**：抽象 `LoadBalancer` 接口，支持**轮询（RoundRobin）/ 随机（Random）/ 一致性哈希（ConsistentHash，64 虚拟节点）**；仅对网络/超时类错误自动换节点重试，业务错误不误重试；
  - **发布订阅（`TopicServer`）**：支持主题创建/删除/订阅/取消/广播推送与断连自动清理。
- **上层可演示应用：`PulseConfig` 分布式配置中心**：
  - 完整串联 `PulseNet + PulseRPC + RegistryServer + TopicServer`；
  - 支持**版本号递增、CAS 乐观锁防并发写覆盖、变更历史审计与一键回滚、原子落盘持久化（`.tmp` + `rename`）、本地缓存降级兜底、Pub/Sub 毫秒级热推送**；
  - 内置轻量 HTTP 网关 + **Web 可视化控制台** + **动态限流 & 维护开关实时业务联动沙盒**，一键脚本启动即可在浏览器交互演示。

---

## 整体架构

```mermaid
flowchart TD
    subgraph AppLayer["上层应用：PulseConfig 分布式配置中心"]
        WebUI["Web 可视化控制台\nhttp://localhost:8085"]
        Gateway["HTTP 网关 + 实时业务沙盒\n动态限流 / 维护开关 / 热推送流"]
        CLI["config_cli 交互式终端"]
        WebUI --> Gateway
    end

    subgraph RPCClient["PulseRPC 客户端层 (include/rpc/client)"]
        RC["RpcClient\n强类型 callTyped / 连接池 / 智能重试"]
        SD["ServiceDiscovery\nRoundRobin / Random / ConsistentHash"]
        CM["CallManager\nRID 多路复用 / 毫秒超时 / 断连唤醒"]
        TS["TopicSubscriber\n实时热更新订阅回调"]
        RC --> SD
        RC --> CM
        TS --> CM
    end

    subgraph RPCServer["PulseRPC 服务端层 (include/rpc/server)"]
        RegSrv["RegistryServer\n注册 / 发现 / 上下线推送"]
        RpcSrv["RpcServer\nServiceRouter + Worker ThreadPool"]
        TopicSrv["TopicServer\nTopicBroker 广播推送"]
    end

    subgraph CoreLayer["公共协议与可插拔传输层"]
        Proto["LVProtocol 帧编解码 + Dispatcher 类型分发"]
        Trans["transport.hpp 传输抽象接口"]
        B1["PulseNet 后端（默认）\n自研多 Reactor / readv / 发送快路径"]
        B2["Muduo 后端（可选）\n-DRPC_TRANSPORT=muduo"]
        Proto --> Trans
        Trans --> B1
        Trans --> B2
    end

    Gateway --> RC
    Gateway --> TS
    CLI --> RC
    CLI --> TS
    RPCClient --> CoreLayer
    CoreLayer --> RPCServer
```

---

## 实测性能数据（PulseNet vs Muduo 同口径对比）

测试环境：WSL 2 Ubuntu 22.04，`g++ 11.4.0` Release 构建，开启 `TCP_NODELAY`，完整压测数据与复现命令见 [docs/benchmark.md](docs/benchmark.md)。

| 并发配置（客户端线程 × 请求数 / IO / Worker） | 传输后端 | 总请求 / 成功 | 耗时 | 吞吐量 (QPS) | 平均延迟 | P50 | P95 | P99 |
|---|---|---|---|---:|---:|---:|---:|---:|
| `4 × 2500`（IO=2, Worker=4） | **Muduo** | 10,000 / 10,000 | 0.85 s | 11,718.96 QPS | 0.32 ms | 0.31 ms | 0.41 ms | 0.52 ms |
| `4 × 2500`（IO=2, Worker=4） | **PulseNet** | 10,000 / 10,000 | 0.82 s | **12,248.52 QPS (+4.5%)** | 0.32 ms | **0.30 ms** | 0.42 ms | 0.53 ms |
| `8 × 2500`（IO=4, Worker=4） | **Muduo** | 20,000 / 20,000 | 1.19 s | 16,856.98 QPS | 0.45 ms | 0.41 ms | 0.63 ms | 1.52 ms |
| `8 × 2500`（IO=4, Worker=4） | **PulseNet** | 20,000 / 20,000 | 1.14 s | **17,592.24 QPS (+4.4%)** | **0.44 ms** | 0.41 ms | **0.61 ms** | **1.48 ms** |

---

## 快速开始

### 1. 克隆、安装依赖与编译（默认自研 `PulseNet` 后端，零 Muduo 依赖）

```bash
git clone https://github.com/zhang-shiyang/PulseRPC.git
cd PulseRPC
sudo apt update && sudo apt install -y g++ cmake make pkg-config libjsoncpp-dev

# Release 构建：优先复用同级 ../PulseNet，找不到时自动通过 CMake FetchContent 拉取 PulseNet v1.0.0
# 如需切换为原生 Muduo 后端，可传 -DRPC_TRANSPORT=muduo
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
```

### 2. 运行全部自动化集成测试

```bash
# 覆盖非对象 JSON 防护、整型溢出与超大包快速失败、线程池背压、异常隔离与冷启动并发去重
./build/security_audit_test

# 覆盖负载均衡、150ms 超时、业务线程池并发、强杀断连唤醒、多节点故障转移
./build/phase2_test

# 覆盖 LVProtocol 畸形包拦截、强类型 C++11 模板 RPC 与参数类型不匹配拦截
./build/phase3_test

# 覆盖 PulseConfig 增删改查、CAS 乐观锁、Pub/Sub 热推送、本地缓存降级、持久化重启恢复、双节点故障转移
./build/config_center_test
```

### 3. 一键启动 `PulseConfig` 分布式配置中心（含 Web 控制台）

```bash
./apps/config_center/start_demo.sh
```

启动后在浏览器访问 **`http://localhost:8085`**，可直接体验：
- 配置增删改查、CAS 版本冲突拦截、历史版本审计与**一键回滚**；
- 实时修改 `biz.rate_limit` / `biz.maintenance_mode` / `biz.welcome_msg`，通过右侧业务沙盒与 `Topic: cfg:*` 事件流亲眼验证**免重启毫秒级热生效**。

### 4. 极简强类型 RPC 代码示例

**服务端（一行注册方法，开启多线程 Reactor + 业务线程池）：**
```cpp
#include "rpc/server/servers.hpp"

int main() {
    // io_threads = 2, worker_threads = 4
    rpc::server::RpcServer server(rpc::Address("127.0.0.1", 9090), false, rpc::Address(), 2, 4);
    server.registerTypedMethod("Add", [](int a, int b) { return a + b; });
    server.start();
}
```

**客户端（一行强类型调用，支持超时与自动重试）：**
```cpp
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

### 5. 运行双后端对比压测

```bash
# 用法：./build/rpc_bench_<backend> <客户端线程数> <每线程请求数> <服务端IO线程> <服务端业务线程>
./build/rpc_bench_pulsenet 8 2500 4 4
./build/rpc_bench_muduo    8 2500 4 4   # 仅在本机安装了 Muduo 时生成
```

---

## 目录结构

```text
PulseRPC/
├── .github/workflows/ci.yml     # GitHub Actions 自动构建与全量测试 CI
├── CMakeLists.txt               # 支持本地 ../PulseNet 与 FetchContent(v1.0.0) 自动拉取
├── LICENSE                      # MIT License
├── README.md
├── docs/
│   ├── architecture.md          # 分层架构图、模块定位、调用时序图与 LV 帧协议
│   ├── bugfix-log.md            # 8 类真实并发/协议/生命周期 Bug 踩坑复盘
│   ├── changelog.md             # 5 阶段演进留痕与里程碑记录
│   └── benchmark.md             # PulseNet vs Muduo 双后端压测报告
├── include/rpc/                 # 核心头文件库（rpc_core）
│   ├── common/                  # logger.hpp / utils.hpp / thread_pool.hpp / typed_rpc.hpp
│   ├── protocol/                # protocol_types.hpp / message.hpp / lv_codec.hpp / dispatcher.hpp
│   ├── transport/               # transport.hpp / default_transport.hpp / pulsenet_transport.hpp / muduo_transport.hpp
│   ├── server/                  # service_router.hpp / registry_service.hpp / topic_broker.hpp / servers.hpp
│   └── client/                  # call_manager.hpp / rpc_invoker.hpp / service_discovery.hpp / topic_subscriber.hpp / clients.hpp
├── apps/
│   └── config_center/           # PulseConfig 分布式配置中心（store / sdk / server / cli / web_gateway / index.html / test）
├── examples/                    # direct_rpc / registry_rpc / pubsub 三套基础示例
├── tests/                       # phase2_test / phase3_test 自动化测试
├── benchmarks/                  # rpc_bench 多线程 QPS & P99 延迟压测工具
└── demo/                        # 早期 JsonCpp / Muduo 学习示例
```
