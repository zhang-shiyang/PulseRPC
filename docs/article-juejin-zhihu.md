# 开源一个轻量级 C++11 分布式 RPC 框架 PulseRPC：自带配置中心与双网络后端，实测 1.73 万 QPS

最近把自己打磨了一段时间的 C++11 分布式 RPC 框架 `PulseRPC` 整理成了独立开源仓库（MIT 协议，已配好 GitHub Actions CI）。这篇直接介绍一下项目的定位、核心设计和实测表现，方便同行快速判断是否值得 Star 或拿去二次开发。

## 为什么做 PulseRPC

学 C++ 后端或做中小型分布式服务时，选 RPC 框架经常会遇到一个尴尬的断层。像 gRPC、brpc 这类工业级框架非常成熟，但源码动辄几十万行，Protobuf、Abseil、Bazel 一套依赖配下来门槛不低，想通读底层链路或者魔改并不轻松；反过来，网上很多 C++ RPC 教学 Demo 只有几百行，跑通一个 `Add(1, 2)` 就结束了，缺少请求超时、断连清理、业务线程池、负载均衡、失败重试和畸形包防护，真拿来压测或接业务很容易挂。

`PulseRPC` 想卡在中间这个甜点位：核心框架采用纯 C++11 头文件分层设计，代码量精简、模块边界清楚，同时把超时控制、断连唤醒、并发线程池、服务发现、故障转移、安全防护以及一个可运行的分布式配置中心 `PulseConfig` 全部补齐，做到 `git clone` 后一条 CMake 命令就能编译并跑完所有测试和压测。

- GitHub 仓库：https://github.com/zhang-shiyang/PulseRPC
- 底层自研网络库 PulseNet：https://github.com/zhang-shiyang/PulseNet

<!-- 如需配 GitHub 仓库主页截图，可将图片放到 docs/images/repo-home.png 后取消下行注释 -->
<!-- ![PulseRPC GitHub 仓库主页](./images/repo-home.png) -->

---

## 10 秒看懂 API 设计

`PulseRPC` 提供了 C++11 强类型模板封装，不需要手写 `.proto` 文件，也不必每次手动拼装 `Json::Value`。下面是一段真实可运行的服务端与客户端代码（完整示例见仓库 `examples/` 和 `tests/phase3_test.cpp`）：

```cpp
// 服务端：2 个 I/O 线程 + 4 个业务 Worker 线程，一行注册强类型方法
#include "rpc/server/servers.hpp"

int main() {
    rpc::server::RpcServer server({"127.0.0.1", 9090}, false, rpc::Address(), 2, 4);
    server.registerTypedMethod("Add", [](int a, int b) { return a + b; });
    server.start();
    return 0;
}
```

```cpp
// 客户端：支持强类型同步调用、std::future 异步调用与回调模式
#include "rpc/client/clients.hpp"

int main() {
    rpc::client::RpcClient client(false, "127.0.0.1", 9090);
    client.setTimeout(1000);

    // 1. 强类型同步调用
    int sum = 0;
    client.callTyped<int>("Add", sum, 11, 22); // sum == 33

    // 2. 异步 future 调用
    rpc::client::RpcInvoker::JsonAsyncResponse fut;
    client.call("Add", rpc::packTypedParams(33, 44), fut);
    int async_sum = fut.get().asInt(); // 77

    // 3. 回调调用（超时或断连同样会触发回调，避免调用方挂死）
    client.call("Add", rpc::packTypedParams(55, 66), [](const Json::Value &res) {
        if (!res.isNull()) { /* handle res.asInt() */ }
    });
    return 0;
}
```

如果把客户端第一个参数改成 `true` 并传入注册中心地址，上面的调用会自动切换为“服务发现 + 负载均衡 + 节点故障自动重试”模式，业务代码不需要修改。

---

## 核心特性与架构设计

整个框架按职责拆成五层，放在 `include/rpc/` 下：`common`（日志、有界线程池、强类型模板封装）、`protocol`（LV 帧编解码、消息体、分发器）、`transport`（网络抽象与双后端适配）、`server`（路由、注册中心、Topic Broker）和 `client`（在途请求管理、服务发现、负载均衡、订阅端）。

<!-- 如需配架构图，可将 docs/architecture.md 中的架构图导出为 docs/images/architecture.png 后取消下行注释 -->
<!-- ![PulseRPC 整体架构图](./images/architecture.png) -->

相比普通 RPC 轮子，主要补齐了下面 5 块能力：

### 1. 双网络后端零侵入切换（自研 PulseNet / 原版 Muduo）

为了避免上层业务和具体网络库死绑，`include/rpc/transport/transport.hpp` 抽象了 `BaseBuffer`、`BaseConnection`、`BaseServer`、`BaseClient` 四个接口，并提供了自研 Reactor 网络库 `PulseNet` 与原版 `Muduo` 两套适配器。

编译时只需传入 `-DRPC_TRANSPORT=pulsenet`（默认，CMake 会优先探测同级 `../PulseNet`，找不到则通过 `FetchContent` 自动拉取 `PulseNet v1.0.0`）或 `-DRPC_TRANSPORT=muduo`，上层路由、注册中心和配置中心代码一行不用改。这让你可以在同一套 RPC 协议下直接做不同网络库的同口径对比压测。

### 2. LV 帧协议安全校验、毫秒超时与断连零泄漏清理

传输层采用自定义长度前缀协议：`| total_len(4B) | mtype(4B) | idlen(4B) | rid | json_body |`，在 `lv_codec.hpp` 和 `message.hpp` 里做了完整的边界防御：

- 拦截负数帧长、`idlen = INT32_MIN` 引发的有符号整数溢出、超过 1MB 的大包以及非 JSON Object 报文（防止 `[1, 2, 3]` 等合法 JSON 触发 `jsoncpp` 抛出 `Json::LogicError` 导致进程退出）。
- 服务端 `ServiceRouter` 对用户回调做了 `try-catch` 异常隔离，单个接口抛异常只返回 `RCODE_INTERNAL_ERROR`，不会拖垮整个服务端进程。
- 客户端 `CallManager` 内置独立超时监控线程（空闲时休眠在 `condition_variable` 上，不空转 CPU），并在断连回调中按连接批量摘除在途请求，配合入表后的二次连接检查，杜绝服务端突然崩溃（`SIGKILL`）引起的客户端永久阻塞或 pending map 内存泄漏。

### 3. 多策略负载均衡、智能故障转移与有界业务线程池

- `ServiceDiscovery` 内置了 3 种负载均衡策略：原子轮询（RoundRobin）、`thread_local` 随机（Random）以及带 64 个虚拟节点的一致性哈希（ConsistentHash，支持按 `hash_key` 路由）。
- `RpcClient` 在连接失败、断连或超时时自动切换健康节点重试；遇到方法不存在或参数类型错误等业务错误则直接返回，避免无意义重试。冷启动多线程并发调用同一节点时通过 `_connect_mutex` + 双重检查避免重复建连。
- `RpcServer` 支持配置独立业务 `ThreadPool`，把网络 I/O 和耗时计算彻底拆开；线程池默认带 `10000` 队列上限，洪峰过载时直接向客户端快速失败返回错误码，防止内存被打满。

### 4. 基于框架落地的分布式配置中心 PulseConfig + Web 控制台

为了验证框架在真实分布式场景下的可用性，仓库 `apps/config_center/` 内置了一套轻量级分布式配置中心（Mini-Nacos）：

- 服务端（`config_server`）通过强类型 RPC 注册了增删改查和历史记录 5 个接口，支持 CAS 乐观锁防并发覆盖，以及写 `.tmp` 后 `rename` 的原子持久化落盘。
- 客户端 SDK（`config_sdk.hpp`）组合了 `RpcClient` 和 `TopicClient`，支持配置变更毫秒级热推送；当远端配置中心不可用时，读接口自动降级读取本地缓存。
- 自带一个 290 行零外部依赖的 HTTP 网关（`mini_http.hpp` + `config_web_gateway.cpp`，限制最大 1MB 请求体）和单页 Web 控制台（`wwwroot/index.html`），可以在页面上实时修改限流阈值、维护模式开关和欢迎语，并立刻看到内嵌业务接口返回 `200 / 429 / 503` 的热生效结果。

<!-- 如需配 Web 控制台截图，可运行 ./apps/config_center/start_demo.sh 后访问 http://127.0.0.1:8085 截图放到 docs/images/web-console.png -->
<!-- ![PulseConfig Web 控制台](./images/web-console.png) -->

### 5. 完整的自动化测试与 GitHub Actions CI

仓库自带 4 套自动化测试，每次 Push 都会在 GitHub Actions（Ubuntu 22.04 Release）自动构建并运行：

- `security_audit_test`（5 项）：非对象 JSON 与畸形响应防护、`INT32_MIN` 溢出与超 1MB 拦截、有界线程池背压、服务端异常隔离与回调超时、8 线程冷启动并发建连去重。
- `phase2_test`（4 项）：3 种负载均衡、150ms 超时与业务线程池并发、强杀服务端断连秒级唤醒、双节点故障转移重试。
- `phase3_test`（2 项）：LV 协议编解码与畸形包拦截、C++11 强类型 RPC 调用与类型校验。
- `config_center_test`（3 项）：CRUD/CAS/热推送、断网本地缓存降级与重启持久化恢复、多节点配置中心故障转移。

![PulseRPC 自动化测试终端输出](./images/tests-terminal.png)

---

## 实测压测数据与性能分析

测试环境为 WSL 2（Ubuntu 22.04，Linux 6.18，g++ 11.4.0，CMake Release 构建，`-Wall -Wextra` 零警告），本地回环运行 `benchmarks/rpc_bench.cpp`（完整同步 RPC 往返：JSON 参数打包 -> LV 封包 -> TCP 收发 -> 投递业务线程池执行 `Add` -> 回包解码唤醒 `future`）：

| 并发配置（客户端线程 x 请求数 / IO / Worker） | 传输后端 | 成功 / 总数 | 耗时 | 吞吐量 (QPS) | 平均延迟 | P50 | P95 | P99 |
|---|---|---|---|---|---|---|---|---|
| 4 x 2500 (IO=2, Worker=4) | Muduo | 10,000 / 10,000 | 0.96 s | 10,395.55 | 0.36 ms | 0.35 ms | 0.48 ms | 0.63 ms |
| 4 x 2500 (IO=2, Worker=4) | PulseNet | 10,000 / 10,000 | 0.92 s | 10,812.25 | 0.33 ms | 0.32 ms | 0.45 ms | 0.56 ms |
| 8 x 2500 (IO=4, Worker=4) | Muduo | 20,000 / 20,000 | 1.26 s | 15,879.28 | 0.48 ms | 0.46 ms | 0.66 ms | 0.83 ms |
| 8 x 2500 (IO=4, Worker=4) | PulseNet | 20,000 / 20,000 | 1.15 s | 17,323.70 | 0.45 ms | 0.44 ms | 0.62 ms | 0.73 ms |

![PulseNet vs Muduo RPC 对比压测终端输出](./images/benchmark-terminal.png)

从压测结果里有两个比较直观的结论：

1. 切换到自研 `PulseNet` 后端后，在同参数下吞吐领先原版 `Muduo` 约 4% 到 9%，P99 延迟从 0.83ms 降到 0.73ms。差距没有拉到几倍的原因很清楚：在完整的 JSON-RPC 链路里，真正吃 CPU 的大头是每次请求的 `jsoncpp` 序列化、反序列化、多次堆内存分配以及 I/O 线程到 Worker 线程池的跨线程调度，底层 `epoll` 本身只占一小部分开销。
2. 细节调优对小包 RTT 的影响非常直接。压测过程中将请求 ID 生成器 `UuidGenerator` 的随机引擎改成 `thread_local` 消除了频繁访问系统熵池的瓶颈，同时在两个后端适配器里默认开启 `TCP_NODELAY`，避免了 Nagle 算法和延迟 ACK 把单次往返拖到几十毫秒。

---

## 适合谁用，以及目前的边界

比较适合下面三类朋友看一看或拿去用：

- 正在系统学习 C++11 网络编程、RPC 原理、并发锁粒度控制和多线程压测的开发者（仓库 `docs/` 里保留了完整的架构图和 13 个真实 Bug 的排查复盘）。
- 想找一个依赖极少（只需要 `libjsoncpp-dev` 和 CMake）、带注册中心和配置中心的轻量级 C++ RPC 底座，拿来做课程项目、毕设或中小型内部服务的同学。
- 对自研网络库抽象层设计感兴趣，想看 `PulseNet` 和 `Muduo` 如何在同一套上层框架下共存对比的同行。

同时把当前版本（`v1.0.1`）还没做到的边界也如实说明：

1. 测试数据全部基于单机 WSL 2 回环网卡测得，还没有跨物理机真实网络丢包、抖动和长稳运行数据。
2. 序列化层目前选择 JSON 换取零代码生成链和直观的调试体验，吞吐上限不如 Protobuf。后续如果想把 QPS 推到更高量级，优先替换 `BaseMessage` 为二进制序列化收益最大。
3. 发现模式下的业务调用支持节点故障重试，但控制面客户端（`RegistryClient`、`DiscoveryClient`、`TopicClient`）和直连模式客户端目前只在构造时建连一次；如果注册中心或 Broker 进程中途重启，自动重连与服务/订阅状态重放机制还在后续计划中。
4. 默认面向可信内网场景，尚未集成 TLS 加密和 Token 鉴权，不建议直接暴露在公网环境。

---

## 快速体验与文档导航

```bash
git clone https://github.com/zhang-shiyang/PulseRPC.git
cd PulseRPC
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j

# 运行安全审计、核心容错与配置中心全套测试
./build/security_audit_test && ./build/phase2_test && ./build/phase3_test && ./build/config_center_test

# 一键启动配置中心 + Web 控制台（访问 http://127.0.0.1:8085）
./apps/config_center/start_demo.sh
```

- GitHub 仓库：https://github.com/zhang-shiyang/PulseRPC
- 系统架构与协议说明：`docs/architecture.md`
- 13 个真实并发与协议 Bug 复盘：`docs/bugfix-log.md`
- 双后端完整压测报告：`docs/benchmark.md`

如果项目对你有参考价值，欢迎去 GitHub 点个 Star；代码里有任何可以改进的地方，或者你在用类似架构时踩过其他坑，欢迎直接提 Issue 或在评论区交流。
