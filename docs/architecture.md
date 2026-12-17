# PulseRPC 核心架构与流程说明

本文用通俗的方式记录 `PulseRPC`（原 `rpc`）框架的整体设计：**为什么要分成这些模块、每个模块承担什么职责、以及一次 RPC 调用与发布订阅是如何跑完的**。

核心头文件统一位于 `include/rpc/`（命名空间 `rpc`、`rpc::server`、`rpc::client`）。

---

## 一、整体分层架构

框架按**“传输解耦 → 协议编解码与分发 → 业务角色封装”**自底向上分层，客户端与服务端共享 `common/`、`protocol/`、`transport/` 三层基础能力：

```mermaid
flowchart TD
    subgraph ClientSide["客户端层 (include/rpc/client)"]
        RpcClient["RpcClient (总入口 & 连接池)"]
        DiscoveryClient["DiscoveryClient / RegistryClient"]
        TopicClient["TopicClient"]
        RpcInvoker["RpcInvoker (同步/异步/回调)"]
        ServiceDiscovery["ServiceDiscovery + HostPool"]
        TopicSubscriber["TopicSubscriber"]
        CallManager["CallManager (RID 请求-响应对账)"]

        RpcClient --> RpcInvoker
        RpcClient --> DiscoveryClient
        DiscoveryClient --> ServiceDiscovery
        TopicClient --> TopicSubscriber
        RpcInvoker --> CallManager
        ServiceDiscovery --> CallManager
        TopicSubscriber --> CallManager
    end

    subgraph ServerSide["服务端层 (include/rpc/server)"]
        RpcServer["RpcServer"]
        RegistryServer["RegistryServer"]
        TopicServer["TopicServer"]
        ServiceRouter["ServiceRouter (方法查找/参数校验/执行)"]
        RegistryService["RegistryService (Provider + Discoverer)"]
        TopicBroker["TopicBroker (主题广播)"]

        RpcServer --> ServiceRouter
        RegistryServer --> RegistryService
        TopicServer --> TopicBroker
    end

    subgraph Shared["公共协议与传输层"]
        Dispatcher["protocol/dispatcher.hpp (按 MType 分发)"]
        Message["protocol/message.hpp + protocol_types.hpp"]
        Codec["protocol/lv_codec.hpp (LV 长度分包)"]
        Transport["transport/transport.hpp (网络抽象接口)"]
        Muduo["transport/muduo_transport.hpp (Muduo 实现 / 未来可换 reactor-net)"]
        Common["common/logger.hpp + utils.hpp (日志/JSON/UUID)"]

        Dispatcher --> Message
        Codec --> Message
        Muduo --> Transport
        Muduo --> Codec
    end

    ClientSide --> Dispatcher
    ServerSide --> Dispatcher
    Dispatcher --> Muduo
    Message --> Common
```

---

## 二、每个模块的定位（通俗版）

可以把整套框架理解成一个**“点外卖 + 平台中介 + 群广播”**系统：

### 1. 公共基础与协议层（双方共同遵守的规则）

| 模块 | 类比角色 | 核心职责 | 源码位置 |
|---|---|---|---|
| **`logger` + `utils`** | 工具箱 | 线程安全日志宏（`DLOG/ILOG/ELOG`）、`JsonUtil` 序列化、`UuidGenerator` 生成唯一单号（`thread_local` 随机引擎 + 原子自增） | `include/rpc/common/logger.hpp`, `utils.hpp` |
| **`protocol_types`** | 暗语词典 | 定义 JSON 字段宏（`KEY_*`）、`Address`、`MType`、`RCode`、`TopicOptype`、`ServiceOptype` 与错误描述表 | `include/rpc/protocol/protocol_types.hpp` |
| **`message`** | 信纸模板 | 封装 `RpcRequest/Response`、`ServiceRequest/Response`、`TopicRequest/Response` 及字段合法性 `check()` 与 `MessageFactory` | `include/rpc/protocol/message.hpp` |
| **`lv_codec`** | 打包拆包机 | 实现 LV 长度前缀协议（`| 4B total_len | 4B mtype | 4B idlen | rid | JSON body |`），解决 TCP 粘包与半包，并校验帧长度与消息合法性 | `include/rpc/protocol/lv_codec.hpp` |
| **`dispatcher`** | 前台分拣员 | 按消息的 `MType` 路由并向下转型交给对应业务处理器（查表后先释放锁再回调，避免持锁死锁） | `include/rpc/protocol/dispatcher.hpp` |

### 2. 传输抽象与网络层（可插拔底座）

| 模块 | 类比角色 | 核心职责 | 源码位置 |
|---|---|---|---|
| **`transport`** | 插座标准 | 定义 `BaseBuffer`、`BaseProtocol`、`BaseConnection`、`BaseServer`、`BaseClient` 抽象接口，屏蔽底层网络库差异 | `include/rpc/transport/transport.hpp` |
| **`muduo_transport`** | 物流网（Muduo） | 基于 `Muduo` 实现上述抽象接口，支持服务端配置 `io_threads` 开启多线程 Reactor；未来可并行接入 `reactor-net` 实现双后端 | `include/rpc/transport/muduo_transport.hpp` |

### 3. 服务端层（提供服务的三个角色）

| 模块 | 类比角色 | 核心职责 | 源码位置 |
|---|---|---|---|
| **`service_router`** | 业务总台 + 质检员 | 通过 `MethodBuilder` 注册方法元数据（入参/返回值类型与回调），请求到达时完成查找 → 入参校验 → 执行 → 返回值校验 → 回包 | `include/rpc/server/service_router.hpp` |
| **`registry_service`** | 中介中心大脑 | `ProviderRegistry` 维护服务节点表，`DiscoveryRegistry` 维护订阅发现者表；`RegistryService` 统筹注册、发现、断连自动下线与上下线推送 | `include/rpc/server/registry_service.hpp` |
| **`topic_broker`** | 群聊广播大脑 | 维护主题表与订阅者双向映射，支持创建/删除/订阅/取消/广播发布，连接断开自动清理订阅关系 | `include/rpc/server/topic_broker.hpp` |
| **`servers`** | 服务端整机门面 | 装配网络服务 + `Dispatcher` + 业务大脑，对外提供 `RegistryServer`、`RpcServer`、`TopicServer` | `include/rpc/server/servers.hpp` |

### 4. 客户端层（发起调用与接收推送）

| 模块 | 类比角色 | 核心职责 | 源码位置 |
|---|---|---|---|
| **`call_manager`** | 快递单号对账本 | 多请求复用同一长连接的核心：发包前登记 `rid -> promise / callback`，收包后按 `rid` 精准匹配并交付结果，防止串号与泄漏 | `include/rpc/client/call_manager.hpp` |
| **`rpc_invoker`** | 点餐员 | 封装同步阻塞、`std::future` 异步、回调异步三种 RPC 调用风格，统一组装 `RpcRequest` 并校验 `RpcResponse` | `include/rpc/client/rpc_invoker.hpp` |
| **`service_discovery`** | 地址本 + 轮班表 | `ServiceRegistrar` 负责上报服务；`ServiceDiscovery` + `HostPool` 缓存节点列表、轮询负载均衡，并响应注册中心上下线推送 | `include/rpc/client/service_discovery.hpp` |
| **`topic_subscriber`** | 群聊客户端管家 | 发起主题增删订取发操作，维护本地 `topic -> callback` 映射并分发服务端推送消息 | `include/rpc/client/topic_subscriber.hpp` |
| **`clients`** | 客户端整机门面 | 对外提供 `RegistryClient`、`DiscoveryClient`、`RpcClient`（含多节点连接池）、`TopicClient` | `include/rpc/client/clients.hpp` |

---

## 三、核心流程：一次带服务发现的 RPC 调用

```mermaid
sequenceDiagram
    participant App as 业务代码
    participant RC as RpcClient
    participant SD as ServiceDiscovery
    participant Reg as RegistryServer
    participant Inv as RpcInvoker / CallManager
    participant Srv as RpcServer / ServiceRouter

    Note over RC,Reg: 1. 服务发现与连接复用
    App->>RC: client.call("Add", {11, 22}, result)
    RC->>SD: discover("Add")
    alt 本地 HostPool 无缓存
        SD->>Reg: REQ_SERVICE (SERVICE_DISCOVER)
        Reg-->>SD: RSP_SERVICE (hosts 列表)
        SD->>SD: 初始化 HostPool 并轮询选出节点
    else 本地已有缓存
        SD->>SD: HostPool 轮询选出节点
    end
    RC->>RC: 从连接池取出或新建到目标节点的 TCP 连接

    Note over Inv,Srv: 2. 打包发送与 RID 登记
    RC->>Inv: call(conn, "Add", params, result)
    Inv->>Inv: 生成唯一 rid，构造 RpcRequest，登记 rid -> promise
    Inv->>Srv: LVProtocol 打包 |len|mtype|idlen|rid|json| 发送

    Note over Srv: 3. 服务端拆包、分发与执行
    Srv->>Srv: LVProtocol 拆包 + check() -> Dispatcher(REQ_RPC) -> ServiceRouter
    Srv->>Srv: 查找 Add -> 校验参数 -> 执行回调得 33 -> 校验返回值
    Srv-->>Inv: 构造 RpcResponse (复用原 rid) 打包回传

    Note over Inv,App: 4. 客户端对账唤醒
    Inv->>Inv: Dispatcher(RSP_RPC) -> CallManager::onResponse 按 rid 取出 promise
    Inv-->>App: 唤醒等待线程，返回 result = 33
```

---

## 四、LV 帧协议格式

```text
+---------------+---------------+---------------+---------------+---------------+
| total_len(4B) |   mtype(4B)   |   idlen(4B)   |  rid(idlen B) |  body (JSON)  |
+---------------+---------------+---------------+---------------+---------------+
|<-- 网络字节序大端存储，total_len = 4 + 4 + idlen + body_len，单帧上限 1 MB -->|
```

- **粘包/半包处理**：`canProcessed()` 先判断缓冲区是否达到 `4 + total_len` 字节，不足则等待下次读事件；收到多条粘包消息时 `MuduoServer/MuduoClient` 在 `while (true)` 循环中连续拆包分发。
- **异常防护**：`total_len` 小于最小头长（8B）或超过 1 MB、或 `idlen < 0` / `body_len < 0`、或 `msg->check()` 失败时直接断开异常连接。
