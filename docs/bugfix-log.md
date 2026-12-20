# PulseRPC 核心 Bug 修复与踩坑记录

本文按“**问题现象与风险 → 根因分析 → 修复方案**”的格式，记录在改造 `rpc` 过程中发现并修复的真实 Bug，方便复盘与面试讲解。

---

## 一、阶段 1 修复清单（并发、协议、边界与生命周期）

### 1. `Dispatcher::onMessage` 持锁执行业务回调导致死锁与并发瓶颈
- **文件**：`include/rpc/protocol/dispatcher.hpp`
- **现象与风险**：多线程下所有收到消息的 I/O 线程都会卡在 `Dispatcher::_mutex` 上串行执行业务回调；如果业务回调里再次操作 `Dispatcher`（例如动态注册处理器），会直接导致自死锁。
- **根因**：原代码在 `onMessage()` 开头加 `std::unique_lock<std::mutex> lock(_mutex)`，随后在锁作用域内直接 `return it->second->onMessage(conn, msg);`。
- **修复**：缩小锁粒度，仅在查表拷贝 `Callback::ptr handler` 时持锁，离开锁作用域后再调用 `handler->onMessage(conn, msg)`；同时在 `CallbackT<T>` 中对 `dynamic_pointer_cast` 结果判空防止空指针解引用。

---

### 2. `LVProtocol` 缺少帧长度合法性校验、`check()` 未调用与 `reserve` 少 4 字节
- **文件**：`include/rpc/protocol/lv_codec.hpp`
- **现象与风险**：
  1. 恶意或损坏报文如果携带负数 `total_len`、超大 `idlen`（导致 `body_len < 0` 转为 `size_t` 极大值），会直接触发 `retrieveAsString()` 越界崩溃或 OOM。
  2. 拆包反序列化后没有调用 `msg->check()`，非法字段会直接透传进业务层。
  3. `serialize()` 只 `reserve(h_total_len)`，忘了加最前面 4 字节 `lenFieldsLength`，每次打包都会触发 `std::string` 二次扩容拷贝。
- **修复**：
  1. `canProcessed()` / `onMessage()` 校验 `total_len` 在 `[8, 1MB]` 范围内，校验 `idlen >= 0 && body_len >= 0`。
  2. 反序列化完成后统一调用 `msg->check()`，校验失败返回 `false` 断开异常连接。
  3. `serialize()` 改为 `result.reserve(lenFieldsLength + h_total_len)`。

---

### 3. `RpcResponse::check()` 误判错误响应为非法消息
- **文件**：`include/rpc/protocol/message.hpp`
- **现象与风险**：当服务端方法未找到或参数校验失败时，`ServiceRouter` 会回传 `rcode != RCODE_OK` 且 `result = Json::Value()`（即 `null`）的 `RpcResponse`。旧版 `RpcResponse::check()` 无条件要求 `_body[KEY_RESULT]` 非空，导致合法的错误响应被校验判为非法。
- **修复**：改为仅当 `rcode() == RCode::RCODE_OK` 时强制校验 `KEY_RESULT` 非空；错误响应允许 `result` 为 `null`。同理优化了 `ServiceResponse::check()`。

---

### 4. `MuduoClient` 未透传连接建立/断开回调且 `_conn` 存在并发读写竞争
- **文件**：`include/rpc/transport/muduo_transport.hpp`
- **现象与风险**：`BaseClient` 定义了 `_cb_connection` 和 `_cb_close`，但旧版 `MuduoClient::onConnection` 只更新了 `_conn`，从未触发这两个回调，导致上层无法感知客户端断连（也无法在断连时清理 pending 请求）；且 I/O 线程修改 `_conn` 与业务线程读取 `_conn` 之间没有锁保护。
- **修复**：为 `MuduoClient::_conn` 增加 `_mutex` 保护；连接建立时触发 `_cb_connection`，断开时先保存旧连接再 `_conn.reset()` 并触发 `_cb_close`。

---

### 5. `HostPool::chooseHost()` 并发除零与 `AddressHash` 哈希碰撞
- **文件**：`include/rpc/client/service_discovery.hpp`、`include/rpc/client/clients.hpp`
- **现象与风险**：
  1. 旧版 `Discoverer` 先调用 `empty()` 再调用 `chooseHost()`，两步之间不在同一把锁内；如果中途收到 `SERVICE_OFFLINE` 把最后一个节点删掉，`_idx++ % _hosts.size()` 会发生**除零崩溃（SIGFPE）**。
  2. 旧版 `AddressHash` 直接拼接 `host.first + std::to_string(host.second)`，没有分隔符，`"127.0.0.1" + 8080` 与 `"127.0.0.18" + 080` 会拼出相同字符串导致碰撞。
- **修复**：
  1. `HostPool::chooseHost(Address &host)` 改为在单次加锁内判空并返回 `bool`，原子完成“判空 + 选取”。同时 `appendHost()` 增加去重。
  2. `AddressHash` 改为 `host.first + ":" + std::to_string(host.second)`。

---

### 6. `UuidGenerator` 每次调用构造 `std::random_device` 造成严重性能瓶颈
- **文件**：`include/rpc/common/utils.hpp`
- **现象与风险**：旧版 `UUID::uuid()` 每次生成请求 ID 都要重新构造 `std::random_device` 和 `std::mt19937`，在高并发 RPC 压测下会频繁触发系统熵池读取，成为 CPU 热点。
- **修复**：改为 `thread_local std::mt19937` 和 `thread_local std::uniform_int_distribution<int>`，每线程只初始化一次随机数引擎，零锁且大幅降低开销。

---

### 7. 服务端 `RegistryService` / `TopicBroker` 并发遍历容器缺少锁保护 & 头文件防护缺失
- **文件**：`include/rpc/server/registry_service.hpp`、`include/rpc/server/topic_broker.hpp`、`include/rpc/server/servers.hpp`、`include/rpc/client/clients.hpp`
- **现象与风险**：
  1. `delProvider`、`delDiscoverer`、`topicRemove`、`onShutdown` 中直接遍历另一对象内部的 `methods` / `subscribers` / `topics`，未对其内部锁加锁，存在并发修改数据竞争；通知推送时持全局锁调用 `conn->send()`，扩大锁粒度。
  2. 原 `rpc_server.hpp` 与 `rpc_client.hpp` 缺少 `#pragma once`；存在 `RCODE_INVALD_PARAMS`、`RCODE_NOT_FOUNT_SERVICE`、`SERVICE_UNKONW`、`topicPulish` 等拼写错误；`test2/rpc_client.cpp` 演示注册中心模式时误把 `enableDiscovery` 写成了 `false`。
- **修复**：为 `Provider`、`Discoverer`、`Subscriber`、`Topic` 增加加锁快照方法（`snapshot*()`），推送消息前先释放容器锁；全量补齐 `#pragma once`，修正所有拼写错误和示例参数。

---

## 验证记录
- **编译环境**：WSL 2 (`Ubuntu-22.04`)，`g++ 11.4.0` + `CMake 3.22.1` + `JsonCpp 1.9.5` + `Muduo`（Release），`-Wall -Wextra` 下全部目标 **0 错误、0 警告**。
- **阶段 1 端到端验证**：
  - 直连模式（`direct_rpc_server` + `direct_rpc_client`）：同步 `33`、异步 `77`、回调 `121` 通过；
  - 注册中心模式（`registry_server` + `registry_rpc_server` + `registry_rpc_client`）：服务注册、发现与三种调用模式全部通过；
  - 发布订阅模式（`topic_broker_server` + `topic_subscriber` + `topic_publisher`）：完整接收 `Hello Topic #0` ~ `#4`。

---

## 二、阶段 2 踩坑与修复记录

### 8. `MuduoClient` 在自身 `EventLoopThread` 断连回调中自析构导致 Mutex 报错
- **文件**：`include/rpc/client/clients.hpp`
- **现象与风险**：在多节点故障转移测试（`phase2_test` TEST 4）中强杀 `node1` 后，stderr 出现 `muduo/base/Mutex.h:151: lock: Unexpected error: Invalid argument.`，且日志显示 `TcpClient::~TcpClient` 是在 I/O 线程而非主线程里执行的。
- **根因**：`RpcClient::newClient()` 给子连接注册 `CloseCallback` 时，在回调里直接调用了 `delClient(host)`（从 `_rpc_clients` 中 `erase` 该 `BaseClient::ptr`）。当节点断开时，该回调运行在 `MuduoClient` 自己的 `EventLoopThread` 中，若这是最后一个 `shared_ptr` 引用，就会在 I/O 线程内部触发 `~MuduoClient() -> ~EventLoopThread()`，导致线程自销毁与锁竞态。
- **修复**：`CloseCallback` 中仅调用 `_call_manager->onConnClosed(conn)` 唤醒所有 pending 请求；连接池条目清理交由 `DiscoveryClient` 所在线程（收到 `SERVICE_OFFLINE` 时）或下次调用的业务线程（检测到 `!client->connected()` 时）安全执行，彻底避免 `EventLoopThread` 自析构。
- **验证**：修复后重新运行 `./build/phase2_test`，4 项测试全部通过且无任何 Muduo Mutex 报错。

---

## 三、阶段 6 安全审计与并发加固修复记录（`v1.0.1`）

### 9. 非对象 JSON 报文与畸形 `ServiceResponse` 触发未捕获 `Json::LogicError` 崩溃（远程 DoS）
- **文件**：`include/rpc/protocol/message.hpp`
- **现象与风险**：只要对端发送合法的非对象 JSON（如 `[1, 2, 3]`、`12345`、`"hello"`），`JsonUtil::unserialize()` 会返回 `true`，随后 `check()` 对非 Object 的 `Json::Value` 执行 `_body["key"]` 访问直接抛出 `Json::LogicError` 触发 `std::terminate()` 进程崩溃；`ServiceResponse::check()` 也未校验 `host` 数组元素为含 `ip/port` 的对象，恶意响应可在 `hosts()` 中同样击穿客户端进程。
- **修复**：在 `JsonMessage::unserialize()` 统一强制要求 `_body.isObject()`，否则重置并返回 `false`；在 `ServiceResponse::check()` 逐项校验 `host` 数组元素的 `isObject()`、`ip` 字符串和 `port` 整型类型。

### 10. 服务端业务回调未做异常隔离，单次异常击穿整个服务端进程
- **文件**：`include/rpc/server/service_router.hpp`、`include/rpc/common/thread_pool.hpp`
- **现象与风险**：`MethodDescriptor::invoke()` 直接裸调用户业务函数，若接口内部抛出 `std::exception` 会直接导致 Worker/I/O 线程触发 `std::terminate()` 拖垮整个服务进程。
- **修复**：在 `MethodDescriptor::invoke()` 外层包裹 `try-catch`，捕获异常后记录日志并返回 `RCODE_INTERNAL_ERROR`；同时在 `ThreadPool::workerLoop()` 增加兜底 `try-catch`。

### 11. `LVProtocol` 解包有符号整数溢出（UB）与发送超 1MB 大包踢断共享长连接
- **文件**：`include/rpc/protocol/lv_codec.hpp`、`include/rpc/transport/pulsenet_transport.hpp`、`include/rpc/transport/muduo_transport.hpp`
- **现象与风险**：
  1. `onMessage()` 先做 `total_len - 8 - idlen` 再判负，当 `idlen == INT32_MIN` 时触发有符号 32 位整数溢出（UB）；
  2. `serialize()` 未校验消息体积上限 `maxFrameSize (1MB)`，超限大包发出后会导致对端直接踢断整条多路复用长连接。
- **修复**：改为先校验 `idlen < 0 || idlen > max_payload_len` 再做减法；`serialize()` 超 1MB 时直接拒绝并返回空串，传输层 `send()` 跳过空串发送。

### 12. `RpcClient` 冷启动并发建连惊群、`CallManager` 判连/入表 TOCTOU 竞态与回调模式吞超时
- **文件**：`include/rpc/client/clients.hpp`、`include/rpc/client/call_manager.hpp`、`include/rpc/client/rpc_invoker.hpp`
- **现象与风险**：
  1. 多线程冷启动同时 `getClient(host)` 会并发创建多条重复 TCP 连接并相互覆盖；
  2. `CallManager::send()` 在 `conn->connected()` 与 `addPending()` 之间若连接恰好断开，请求会被挂在死连接上干等超时；
  3. 回调模式 RPC 超时或断连时 `onCallbackResponse` 仅打日志不触发用户回调。
- **修复**：`RpcClient` 引入 `_connect_mutex` + Double-Checked 保证同节点只建一条连接；`CallManager::send()` 在 `addPending()` 后复查 `!conn->connected()` 并立即摘除；`onCallbackResponse` 失败/超时时统一回调 `cb(Json::Value())`。

### 13. 注册中心 `methods` 无去重膨胀、线程池无界队列、传输层析构顺序与 `mini_http` 大 Body 防护
- **文件**：`include/rpc/server/registry_service.hpp`、`include/rpc/common/thread_pool.hpp`、`include/rpc/server/servers.hpp`、`include/rpc/transport/{pulsenet,muduo}_transport.hpp`、`apps/config_center/mini_http.hpp`
- **修复**：
  1. `Provider::methods` 与 `Discoverer::methods` 改用 `std::unordered_set<std::string>` 自动去重；
  2. `ThreadPool` 增加默认 `10000` 队列上限，过载拒收时 `RpcServer` 立刻回传 `RCODE_INTERNAL_ERROR` 快速失败；
  3. 调整 `PulseNetServer`、`MuduoServer` 与 `MuduoClient` 成员声明顺序并为 `MuduoClient` 补齐显式析构，确保 I/O 线程先停止再销毁状态容器；
  4. `mini_http.hpp` 强制限制 HTTP `Content-Length <= 1MB`，并在线程池拒收时及时关闭 `client_fd`。
- **验证**：新增 `tests/security_audit_test.cpp`（5/5 通过）并接入 CI，连同 `phase2_test`、`phase3_test`、`config_center_test` 全部 0 警告通过。

---

## 四、二次全仓深挖与加固记录（`v1.0.2`）

### 14. 超 1MB 报文发送失败未透传导致客户端干等超时
- **文件**：`include/rpc/transport/transport.hpp`、`pulsenet_transport.hpp`、`muduo_transport.hpp`、`call_manager.hpp`、`service_router.hpp`
- **现象与风险**：`BaseConnection::send()` 原返回 `void`，当 `LVProtocol::serialize()` 拦截超 1MB 大包跳过发送时，`CallManager::send()` 仍把请求挂进 `_pending_calls` 干等超时；服务端回包超 1MB 时客户端同样干等超时。
- **修复**：`BaseConnection::send()` 改为返回 `bool`；客户端发送失败立即摘除 pending 并快速失败；服务端回包超限时自动降级补发轻量 `RCODE_INTERNAL_ERROR` 响应。

### 15. `ServiceDiscovery::discover` 冷启动并发风暴与 `SERVICE_ONLINE` 覆盖竞态
- **文件**：`include/rpc/client/service_discovery.hpp`
- **现象与风险**：多线程冷启动同时查注册中心，且写回 `_method_hosts[method] = pool` 会暴力覆盖期间推送进来的新上线节点并重置轮询计数器。
- **修复**：增加 `_discover_mutex` + 双重检查消除并发风暴，写回时若已有 `HostPool` 则调用 `appendHost()` 合并节点。

### 16. 客户端回调异常隔离、`typed_rpc.hpp` 扩展与 `PulseConfig` 缓存版本单调保护
- **文件**：`topic_subscriber.hpp`、`rpc_invoker.hpp`、`typed_rpc.hpp`、`clients.hpp`、`apps/config_center/{config_store,config_sdk}.hpp`、`wwwroot/index.html`
- **修复**：
  1. 客户端 `TopicSubscriber` 与 `RpcInvoker` 用户回调统一包裹 `try-catch` 防止击穿 I/O 线程；
  2. `typed_rpc.hpp` 补齐 `void` 返回值（配 `callTypedVoid`）、`uint32_t/uint64_t/float` 编解码，并将 `JsonCodec<Json::Value>` 改为 `VType::ANY` 支持返回 JSON 数组；
  3. `ConfigStore` 限制单 key 历史最多 100 条并加固 `loadFromDisk()` 字段类型校验；`ConfigClient` 本地缓存增加版本号单调保护防止旧读倒退覆盖新热推送；移除根目录废弃的 `demo/` 目录。
