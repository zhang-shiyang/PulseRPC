# PulseRPC 改造留痕与复盘记录

本文按时间线记录 `PulseRPC`（原 `rpc`，现与 `PulseNet`、`PulseConfig` 组成 Pulse 微服务基础设施套件）从原始教学 Demo 一步步演进的完整过程：每一步记录**“改造前现状 → 为什么要改 → 具体改动 → 验证结果 → 对应 Commit”**，方便随时复盘。

- 架构与模块流程见 [architecture.md](architecture.md)
- 核心 Bug 深度分析见 [bugfix-log.md](bugfix-log.md)

---

## 基线版本（改造前）

- **原始形态**：全部核心代码以头文件形式平铺在 `RPC/source/{common,client,server}/` 下，联调测试散落在 `source/test/test1~3/`，每个目录单独维护手写 `makefile`，且硬编码了外部 Muduo 路径 `../../../third/build/release-install-cpp11/`。
- **存在的主要痛点**：
  1. **命名混乱与职责耦合**：`client/` 与 `server/` 下存在同名文件（`rpc_registry.hpp`、`rpc_topic.hpp`），`net.hpp` 将协议编解码和 Muduo 网络适配揉在一起，`detail.hpp`/`abstract.hpp`/`PDManager`/`SDescribeFactory`/`Callback1` 等命名语义模糊，且存在多处拼写错误；
  2. **缺乏工程化构建**：无顶层 `CMakeLists.txt`，测试代码与源码混放，Git 索引中目录大小写混用（`RPC/`）且残留失效子模块指针 `RPC/third/muduo`；
  3. **多处并发与协议 Bug**：`Dispatcher` 持锁执行回调、`LVProtocol` 缺少帧长校验与 `check()`、`RpcResponse::check()` 误判错误响应、`HostPool` 并发除零、`MuduoClient` 未透传断连回调等；
  4. **缺少工业级健壮特性**：无请求超时控制、无断连 pending 清理、无服务端业务线程池、负载均衡仅单一轮询、无重试/压测基准。

---

## 阶段 1：目录重构、命名规范化、CMake 工程化与基础 Bug 修复

- **对应 Commit**：`aba213d`（`refactor(rpc): restructure modules, normalize naming, add CMake, and fix core bugs`）
- **为什么改**：先把模块边界、文件/类命名和构建体系彻底理顺，修掉所有明确的基础 Bug，并在 WSL 2 里打通一键编译与三套端到端验证，为阶段 2 的超时/断连清理、业务线程池与服务治理升级打干净地基。

### 具体改动清单

1. **目录结构与构建系统升级**
   - 移除旧的 `RPC/source/` 与零散 `makefile`，清理失效的 `RPC/third/muduo` gitlink，将目录在 Git 索引中统一规范为小写 `rpc/`。
   - 建立标准分层结构：`include/rpc/{common,protocol,transport,server,client}/` + `examples/{direct_rpc,registry_rpc,pubsub}/` + `docs/`。
   - 新增顶层 `CMakeLists.txt`（声明 `rpc_core` INTERFACE 库与 8 个示例目标，支持自动定位 `/usr/local` 下的 Muduo 或通过 `-DMUDUO_ROOT=...` 指定）。
   - 在 WSL 2 (`Ubuntu-22.04`) 中完成 `g++ 11.4.0`、`CMake 3.22.1`、`libjsoncpp-dev` 与原版 `muduo`（Release）的编译安装。

2. **模块拆分与命名规范化**
   - `common/detail.hpp` → 拆为 `common/logger.hpp` + `common/utils.hpp`（`JsonUtil`、`UuidGenerator`）
   - `common/fields.hpp` → `protocol/protocol_types.hpp`
   - `common/abstract.hpp` + `common/message.hpp` → `transport/transport.hpp` + `protocol/message.hpp`
   - `common/net.hpp` → 拆为 `protocol/lv_codec.hpp`（帧编解码）+ `transport/muduo_transport.hpp`（网络适配）
   - `common/dispatcher.hpp` → `protocol/dispatcher.hpp`
   - `server/{rpc_router,rpc_registry,rpc_topic,rpc_server}.hpp` → `server/{service_router,registry_service,topic_broker,servers}.hpp`（`SDescribeFactory` → `MethodBuilder`、`PDManager` → `RegistryService`、`TopicManager` → `TopicBroker`）
   - `client/{requestor,rpc_caller,rpc_registry,rpc_topic,rpc_client}.hpp` → `client/{call_manager,rpc_invoker,service_discovery,topic_subscriber,clients}.hpp`（`Requestor` → `CallManager`、`RpcCaller` → `RpcInvoker`、`Callback/Callback1` → `onAsyncResponse/onCallbackResponse`）
   - 修正全部拼写错误：`RCODE_INVALID_PARAMS`、`RCODE_NOT_FOUND_SERVICE`、`SERVICE_UNKNOWN`、`topicPublish`，所有头文件补齐 `#pragma once`。

3. **修复 7 类核心基础 Bug**（详细根因与方案见 [bugfix-log.md](bugfix-log.md)）
   - `Dispatcher::onMessage` 改为查表拷贝后立即解锁再回调；
   - `LVProtocol` 补齐 `total_len`/`idlen`/`body_len` 越界检查、`msg->check()` 与 `reserve` 长度修正；
   - `RpcResponse::check()` 允许错误响应 `result` 为 `null`；
   - `MuduoClient` 补齐 `_cb_connection`/`_cb_close` 透传与 `_conn` 并发保护，`MuduoServer` 暴露 `io_threads` 参数；
   - `HostPool::chooseHost()` 合并判空与选取防除零，`AddressHash` 加 `:` 分隔防碰撞；
   - `UuidGenerator` 改用 `thread_local` 随机引擎消除热点开销；
   - `RegistryService` / `TopicBroker` 补齐内部容器快照锁并缩小推送时的持锁范围。

4. **文档沉淀**
   - 新增 `rpc/README.md` 与 `rpc/docs/{architecture,bugfix-log,changelog}.md`。

### 验证结果
- **环境**：WSL 2 (`Ubuntu-22.04`)，`g++ 11.4.0` + `CMake 3.22.1` + `JsonCpp 1.9.5` + `Muduo`（Release）。
- **编译**：`cmake -S . -B build && cmake --build build -j`，`-Wall -Wextra` 下 8 个目标全部 **0 错误、0 警告**。
- **端到端运行**：
  - `direct_rpc`（同步 `33` / 异步 `77` / 回调 `121`）通过；
  - `registry_rpc`（注册中心发现 + 同步/异步/回调）通过；
  - `pubsub`（订阅者完整收到 `Hello Topic #0` ~ `#4`）通过。

---

## 阶段 2：RPC 核心健壮性与并发升级（超时、断连清理、业务线程池、负载均衡与重试）

- **为什么改**：阶段 1 跑通了正常路径，但在真实高并发与故障场景下仍有三大短板：① 服务端卡死或断连会导致客户端永久阻塞与 pending 请求泄漏；② RPC 业务在 I/O 线程内同步执行，慢请求会拖死整个网络循环；③ 负载均衡策略单一且缺乏节点故障自动重试能力。

### 具体改动清单

1. **服务端 I/O 线程与业务线程池解耦**
   - 新增 `include/rpc/common/thread_pool.hpp`（固定线程数任务队列 + 优雅退出析构）。
   - `RpcServer`（`include/rpc/server/servers.hpp`）新增 `worker_threads` 构造参数，配置 `> 0` 时将 `REQ_RPC` 请求路由投递到独立业务线程池并发执行，I/O 线程只负责收发与编解码。

2. **客户端调用超时控制、断连清理与建连超时**
   - `CallManager`（`include/rpc/client/call_manager.hpp`）：
     - 为每条 pending 请求记录所属连接 `conn` 与 `deadline`，内置独立超时监控线程（空闲时 `condition_variable` 休眠零 CPU 占用），超时自动移除并按请求类型合成 `RCODE_TIMEOUT` 响应唤醒等待者。
     - 新增 `onConnClosed(conn)`：连接断开时批量摘除并唤醒该连接上所有 pending 请求，返回 `RCODE_DISCONNECTED`，杜绝永久阻塞与内存泄漏；提供 `pendingCount()` 便于监控与测试。
   - `RpcInvoker`（`include/rpc/client/rpc_invoker.hpp`）支持传入 `timeout_ms` 与 `RCode *err_code` 出参，区分可重试错误与业务错误。
   - `MuduoClient`（`include/rpc/transport/muduo_transport.hpp`）改用 `std::condition_variable::wait_for` 支持建连超时，避免连接已宕机节点时无限阻塞。
   - `RegistryClient` / `DiscoveryClient` / `RpcClient` / `TopicClient` 全部接入 `CloseCallback -> CallManager::onConnClosed`（并修复了断连回调内 `EventLoopThread` 自析构竞态，详见 [bugfix-log.md](bugfix-log.md)）。

3. **多策略负载均衡与智能失败重试**
   - `include/rpc/client/service_discovery.hpp` 抽象 `LoadBalancer` 策略接口，实现：
     - `RoundRobinLoadBalancer`（原子轮询）
     - `RandomLoadBalancer`（`thread_local` 随机）
     - `ConsistentHashLoadBalancer`（带 64 虚拟节点的一致性哈希环，支持按 `hash_key` 路由）
   - `RpcClient`（`include/rpc/client/clients.hpp`）新增 `setTimeout()`、`setMaxRetries()`、`setLoadBalanceStrategy()`，同步调用在遇到建连失败、`RCODE_DISCONNECTED`、`RCODE_TIMEOUT` 时自动切换节点重试，业务错误（如参数非法/方法不存在）不误重试。

4. **自动化集成测试**
   - 新增 `tests/phase2_test.cpp` 并接入 `CMakeLists.txt`（`phase2_test` 目标）。

### 验证结果
- **环境**：WSL 2 (`Ubuntu-22.04`)，`g++ 11.4.0` + `CMake 3.22.1`，`-Wall -Wextra` 下 9 个目标全部 **0 错误、0 警告**。
- **`./build/phase2_test` 实测结果（4/4 全部通过）**：
  - `[TEST 1]` 三种负载均衡策略（轮询 / 随机 / 一致性哈希稳定性）通过；
  - `[TEST 2]` 150ms 超时在 `150ms` 精准触发且 `pending=0`；4 个 200ms 并发慢请求通过 4 线程业务线程池并行完成（`402ms`）；
  - `[TEST 3]` 强杀服务端进程（`SIGKILL`）后，客户端 pending 请求在 `151ms` 内被立刻唤醒返回失败且 `pending=0`；
  - `[TEST 4]` 双节点服务发现下强杀 `node1`，客户端触发连接超时 + 自动重试（`attempt 2/3`）平滑故障转移至 `node2`，无任何 Mutex/析构报错。

---

## 阶段 3：强类型 C++11 模板 RPC 封装、协议单测与多线程基准压测

- **为什么改**：
  1. 原来注册和调用每个 RPC 方法都要手写一大堆 `MethodBuilder`、`Json::Value` 字段拼接与 `.asInt()` 强转，既啰嗦又容易拼错字段名；
  2. 缺少协议编解码的畸形包单测和可量化的多线程性能基准数据（QPS / P99 延迟），简历缺乏硬核数据支撑。

### 具体改动清单

1. **强类型 C++11 模板 RPC 封装**
   - 新增 `include/rpc/common/typed_rpc.hpp`：通过 `FunctionTraits` + `JsonCodec<T>` + C++11 `IndexSeq` 自动推导普通函数/Lambda 的参数与返回值类型（支持 `bool`、`int`、`int64_t`、`double`、`std::string`、`const char *`、`Json::Value` 及 0 参数方法），自动注册服务端参数类型校验并完成序列化/反序列化。
   - `RpcServer` 新增 `registerTypedMethod(name, func)`，一行代码注册方法；
   - `RpcClient` 新增 `callTyped<R>(method, out_result, args...)`，一行代码发起强类型调用（原 `Json::Value` 动态接口保持完全兼容）。

2. **协议与强类型自动化单测**
   - 新增 `tests/phase3_test.cpp`（采用 Release 下同样生效的 `CHECK` 宏），覆盖 `LVProtocol` 正常编解码、负数帧长/超大 `idlen` 畸形包拦截、错误响应 `null result` 合法放行，以及强类型 RPC 调用与类型不匹配拦截。

3. **多线程性能压测工具**
   - 新增 `benchmarks/rpc_bench.cpp` 并接入 `CMakeLists.txt`（`rpc_bench` 目标），支持自定义客户端并发线程数、每线程请求数、服务端 I/O 线程数与业务工作线程数，统计并输出 **QPS、成功率、平均延迟、P50 / P95 / P99 延迟**。

### 验证与压测结果（WSL 2 `Ubuntu-22.04`，Release 构建）

- **编译与单测**：`-Wall -Wextra` 下 `phase3_test` 与 `rpc_bench` **0 错误、0 警告**，`./build/phase3_test` 2/2 全部通过。
- **`./build/rpc_bench` 基准压测数据**：

| 并发配置（客户端线程 × 请求数 / 服务端 IO / Worker） | 总请求 / 成功 | 耗时 | 吞吐量 (QPS) | 平均延迟 | P50 | P95 | P99 |
|---|---|---|---|---|---|---|---|
| `4 × 2500`（IO=2, Worker=4） | 10,000 / 10,000 | 1.06 s | **9,450.69 QPS** | 0.40 ms | 0.38 ms | 0.56 ms | **0.72 ms** |
| `8 × 2500`（IO=4, Worker=4） | 20,000 / 20,000 | 1.14 s | **17,555.50 QPS** | 0.44 ms | 0.42 ms | 0.61 ms | **0.74 ms** |

---

## 阶段 4：基于 RPC 框架落地分布式配置中心（Mini-Nacos）

- **为什么改**：单纯的 `Add(1, 2)` 示例无法充分展示框架的工程价值，因此基于本 RPC 框架的全部核心能力（强类型 RPC、注册发现、负载均衡与故障转移、业务线程池、超时控制、Pub/Sub 实时推送）落地一款真正可用的分布式配置中心应用。

### 具体改动清单

1. **版本化持久化存储引擎（`apps/config_center/config_store.hpp`）**
   - 线程安全配置 KV 存储，每次更新递增版本号并记录完整变更历史（`SET` / `DEL` + 时间戳）；
   - 支持 **CAS 乐观锁**（`expected_version >= 0` 时校验版本，防止多客户端并发写覆盖）；
   - 支持 **原子落盘持久化**（先写 `.tmp` 再 `rename` 覆盖 JSON 文件），服务端重启后自动加载恢复。

2. **客户端 SDK（`apps/config_center/config_sdk.hpp`）**
   - `ConfigClient` 封装 `RpcClient`（服务发现 + 负载均衡 + 失败重试）与 `TopicClient`（实时热推送）；
   - 内置本地配置缓存：服务端推送变更时自动刷新缓存；当远端配置中心不可用时，`get()` 自动降级读取本地缓存兜底；
   - 提供 `watch(key, cb)` 与 `watchAll(cb)`，毫秒级接收配置热更新回调。

3. **配置中心服务端与交互式 CLI（`config_server_node.hpp`、`config_server.cpp`、`config_cli.cpp`）**
   - `config_server` 注册 `ConfigSet / ConfigGet / ConfigDel / ConfigList / ConfigHistory` 五个强类型 RPC 方法到注册中心，开启 `io_threads=2, worker_threads=4`，变更时自动向 `TopicServer` 广播推送；
   - `config_cli` 提供交互式命令行控制台，支持 `set / get / del / list / history / watch / watchall / help / quit`。

4. **Web 可视化控制台 + 实时业务联动沙盒（`mini_http.hpp`、`config_web_gateway.cpp`、`wwwroot/index.html`、`start_demo.sh`）**
   - 复用自研 `rpc::ThreadPool` 实现轻量级 HTTP/1.1 网关（`config_web_gateway`，监听 `8085`），对外提供配置增删改查、CAS 冲突返回 `409`、变更历史与一键回滚、业务状态与业务调用 REST API；
   - 内嵌实时下游业务服务（`DemoBusinessService`），通过 `ConfigClient::watchAll()` 监听 `biz.maintenance_mode`、`biz.rate_limit`（5 秒滑动窗口限流）、`biz.welcome_msg`，配置修改后毫秒级热生效，无需重启；
   - 提供零依赖单页 Web 控制台（`wwwroot/index.html`）与一键启动脚本 `apps/config_center/start_demo.sh`。

5. **全链路端到端测试（`apps/config_center/config_center_test.cpp`）**
   - 接入 `CMakeLists.txt`（新增 `config_server`、`config_cli`、`config_web_gateway`、`config_center_test` 四个目标）。

### 验证结果（WSL 2 `Ubuntu-22.04`，Release 构建）
- **编译**：`-Wall -Wextra` 下 `config_server`、`config_cli`、`config_web_gateway`、`config_center_test` 全部 **0 错误、0 警告**。
- **`./build/config_center_test` 实测结果（3/3 全部通过）**：
  - `[TEST 1]` 增删改查、CAS 乐观锁冲突拦截与成功更新、历史记录查询、`watch` 实时热推送与本地缓存自动同步通过；
  - `[TEST 2]` 强杀服务端后 `get()` 自动降级命中本地缓存，重启服务端后从 JSON 持久化文件无损恢复数据与版本号；
  - `[TEST 3]` 双节点部署下强杀节点 1，客户端经注册中心与重试机制无缝故障转移至节点 2。
- **Web 网关与业务热生效验证**：
  - 通过 `POST /api/configs` 动态修改 `biz.rate_limit = 2`，连续 3 次调用 `/api/biz/invoke` 返回 `[200, 200, 429]`；
  - 动态切换 `biz.maintenance_mode = true`，调用 `/api/biz/invoke` 立刻返回 `503 Service Unavailable`。

---

## 阶段 5：接入自研 `PulseNet` 网络库，实现 `PulseNet / Muduo` 双后端切换与同口径对比压测

- **为什么改**：阶段 1 在 `transport/transport.hpp` 中预留了网络库抽象层，但此前只有 `Muduo` 单一实现。现在自研 Reactor 网络库 `PulseNet`（`../pulsenet/`）已全面升级就绪，将其作为第二传输后端接入 `rpc`，一方面摆脱对外部 `Muduo` 的强依赖，另一方面用实测数据验证自研抽象层与自研网络库的真实性能。

### 具体改动清单

1. **新增 `PulseNet` 传输层适配器（`include/rpc/transport/pulsenet_transport.hpp`）**
   - 实现 `PulseNetBuffer`、`PulseNetConnection`、`PulseNetServer`、`PulseNetClient` 及对应工厂（`PulseNetServerFactory` / `PulseNetClientFactory`）；
   - 开启 `SetTcpNoDelay(true)` 降低 RPC 往返延迟；`PulseNetClient` 成员顺序保证 `_client` 先于 `_loopthread` 安全析构，并支持毫秒级建连超时。

2. **统一双后端切换入口（`include/rpc/transport/default_transport.hpp`）**
   - 通过编译期宏 `RPC_USE_PULSENET` 在 `PulseNet` 与 `Muduo` 之间零侵入切换；
   - `servers.hpp` 与 `clients.hpp` 仅修改 1 行 `#include`，**上层 RPC 路由、注册中心、Pub/Sub 与分布式配置中心代码零修改**。

3. **CMake 双后端构建与对比压测支持（`CMakeLists.txt`、`benchmarks/rpc_bench.cpp`）**
   - 自动探测同级 `../pulsenet/`，默认使用 `PulseNet`（也可通过 `-DRPC_TRANSPORT=muduo` 切回 Muduo）；
   - 同时产出 `rpc_bench_pulsenet` 与 `rpc_bench_muduo` 两个压测程序，便于同机同参对比。

### 验证与双后端对比压测结果（WSL 2 `Ubuntu-22.04`，Release 构建）

- **全量测试（`PulseNet` 后端，`-Wall -Wextra` 0 错误 0 警告）**：
  - `phase2_test`（4/4 通过：负载均衡、150ms 超时、业务线程池、强杀断连唤醒、多节点故障转移）
  - `phase3_test`（2/2 通过：LV 畸形包防御、强类型 C++11 RPC）
  - `config_center_test`（3/3 通过：CRUD/CAS/热推送、本地缓存降级/重启持久化恢复、多节点故障转移）
- **Muduo vs PulseNet 同口径对比压测（全部 0 失败）**：

| 并发配置（客户端线程 × 请求数 / IO / Worker） | 传输后端 | 总请求 / 成功 | 耗时 | 吞吐量 (QPS) | 平均延迟 | P50 | P95 | P99 |
|---|---|---|---|---|---|---|---|---|
| `4 × 2500`（IO=2, Worker=4） | **Muduo** | 10,000 / 10,000 | 0.85 s | 11,718.96 QPS | 0.32 ms | 0.31 ms | 0.41 ms | 0.52 ms |
| `4 × 2500`（IO=2, Worker=4） | **PulseNet** | 10,000 / 10,000 | 0.82 s | **12,248.52 QPS (+4.5%)** | 0.32 ms | **0.30 ms** | 0.42 ms | 0.53 ms |
| `8 × 2500`（IO=4, Worker=4） | **Muduo** | 20,000 / 20,000 | 1.19 s | 16,856.98 QPS | 0.45 ms | 0.41 ms | 0.63 ms | 1.52 ms |
| `8 × 2500`（IO=4, Worker=4） | **PulseNet** | 20,000 / 20,000 | 1.14 s | **17,592.24 QPS (+4.4%)** | **0.44 ms** | 0.41 ms | **0.61 ms** | **1.48 ms** |

---

## 阶段 6：安全审计、并发竞态加固与回归测试（`v1.0.1`）

- **为什么改**：在独立仓库发布 `v1.0.0` 后对全量核心代码做了一次全面安全与并发审计，排查出非对象 JSON 远程崩溃、业务异常未隔离、帧长整型溢出、冷启动并发建连惊群、TOCTOU 断连死角、无界线程池队列、传输层析构顺序及 HTTP 大 Body 内存耗尽等 10 处高危与中危隐患。
- **具体改动**：
  1. **协议与异常处理加固**：`JsonMessage::unserialize()` 强制对象根校验、`ServiceResponse::check()` 校验 `host` 数组元素类型；`LVProtocol` 消除 `INT32_MIN` 溢出 UB 并拦截超 1MB 封包；`MethodDescriptor::invoke()` 与 `ThreadPool::workerLoop()` 增加异常隔离沙箱。
  2. **高并发竞态与资源保护**：`RpcClient` 增加 `_connect_mutex` + Double-Checked 消除冷启动建连惊群；`CallManager::send()` 入表后二次校验连接状态消除 TOCTOU；`RpcInvoker::onCallbackResponse` 超时/失败时回调 `Json::Value()`；`RegistryService` 改用 `unordered_set` 去重；`ThreadPool` 增加有界队列背压与快速失败；调整 `PulseNetServer` / `MuduoServer` / `MuduoClient` 析构顺序；`mini_http.hpp` 增加 1MB Body 上限与入队失败防 fd 泄漏。
  3. **回归测试与 CI**：新增 `tests/security_audit_test.cpp`（5 项安全与并发回归测试）并接入 `CMakeLists.txt` 与 `.github/workflows/ci.yml`。
- **验证结果（WSL 2 Release）**：`-Wall -Wextra` 0 错误 0 警告；`security_audit_test`（5/5）、`phase2_test`（4/4）、`phase3_test`（2/2）、`config_center_test`（3/3）全部通过。

---

## 全部阶段总览

- [x] **阶段 1**：目录重构、命名规范化、CMake 工程化与 7 类基础 Bug 修复（`aba213d`）
- [x] **阶段 2**：RPC 核心健壮性与并发升级（超时、断连清理、业务线程池、多策略负载均衡与重试）（`bcfe641`）
- [x] **阶段 3**：强类型 C++11 模板封装、协议单测与多线程压测基准（`bcfe641`）
- [x] **阶段 4**：分布式配置中心（Mini-Nacos）+ Web 可视化控制台 + 实时业务热生效沙盒（`2689669`）
- [x] **阶段 5**：无缝接入自研 `PulseNet` 网络库，实现 `PulseNet / Muduo` 双后端切换与对比压测（`v1.0.0`）
- [x] **阶段 6**：全面安全审计、并发竞态加固与回归测试体系（`v1.0.1`）
- [x] **阶段 7**：二次全仓深挖加固（超限帧快速失败、`ServiceDiscovery` 冷启动合并防覆盖、客户端回调异常隔离、`typed_rpc` 支持 `void`/数组、`PulseConfig` 历史上限与缓存版本单调保护、移除旧 `demo/`）（`v1.0.2`）
