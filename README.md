# PulseRPC

一个基于 C++11 的轻量级高性能分布式 RPC 框架（Pulse 微服务基础设施套件：`PulseNet` → `PulseRPC` → `PulseConfig`），内置 **强类型/动态远程过程调用（同步 / Future 异步 / 回调异步）**、**服务注册与发现（轮询 / 随机 / 一致性哈希负载均衡 + 自动重试）**、**发布订阅（Pub/Sub）** 与 **分布式配置中心 `PulseConfig`**。

底层通过抽象传输层（`transport.hpp`）完全解耦网络库，支持 **自研 `PulseNet`（默认）** 与 **原生 `Muduo`** 双网络后端一键切换与对比压测（`-DRPC_TRANSPORT=pulsenet|muduo`），在 Linux / WSL 2 下使用 `CMake` + `g++` 统一构建。

> 文档导航：[架构与流程图](docs/architecture.md) · [核心 Bug 复盘](docs/bugfix-log.md) · [改造留痕与路线图](docs/changelog.md)

## 目录结构

```text
pulserpc/
├── CMakeLists.txt
├── README.md
├── docs/
│   ├── architecture.md          # 模块定位、分层架构图与调用时序图
│   ├── bugfix-log.md            # 核心 Bug 根因分析与修复记录
│   └── changelog.md             # 改造留痕与后续路线图
├── include/rpc/                 # 核心头文件库（rpc_core）
│   ├── common/                  # 基础工具：logger.hpp / utils.hpp / thread_pool.hpp / typed_rpc.hpp
│   ├── protocol/                # 协议层：protocol_types.hpp / message.hpp / lv_codec.hpp / dispatcher.hpp
│   ├── transport/               # 传输层：transport.hpp / default_transport.hpp / pulsenet_transport.hpp / muduo_transport.hpp
│   ├── server/                  # 服务端：service_router.hpp / registry_service.hpp / topic_broker.hpp / servers.hpp
│   └── client/                  # 客户端：call_manager.hpp / rpc_invoker.hpp / service_discovery.hpp / topic_subscriber.hpp / clients.hpp
├── examples/                    # 三套端到端运行示例
│   ├── direct_rpc/              # 直连模式 RPC（server + client）
│   ├── registry_rpc/            # 注册中心 + 服务发现 RPC（registry_server + rpc_server + rpc_client）
│   └── pubsub/                  # 发布订阅（broker_server + publisher + subscriber）
├── apps/
│   └── config_center/           # PulseConfig 分布式配置中心（持久化/CAS/热推送/降级/Web 控制台/CLI）
├── tests/                       # 自动化集成测试（phase2_test / phase3_test）
├── benchmarks/                  # 多线程 QPS / P99 延迟压测工具（rpc_bench）
└── demo/                        # 早期依赖学习示例（JsonCpp / Muduo）
```

## 编译和运行

在 Linux / WSL 2 环境下使用 CMake 统一构建（同级存在 `../pulsenet/` 时默认使用自研 `PulseNet`，无需外部 Muduo；也可传 `-DRPC_TRANSPORT=muduo` 切换为 Muduo）：

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
```

若本机同时安装了 Muduo，构建产物还会同时包含 `rpc_bench_pulsenet` 与 `rpc_bench_muduo`，可直接跑双后端同口径对比压测：
```bash
./build/rpc_bench_muduo 8 2500 4 4
./build/rpc_bench_pulsenet 8 2500 4 4
```

构建产物位于 `build/` 目录，包含三套可直接联调的示例：

1. **直连模式 RPC**（端口 `9090`）：
   ```bash
   ./build/direct_rpc_server
   ./build/direct_rpc_client
   ```
2. **注册中心 + 服务发现 RPC**（注册中心 `8080`，业务服务 `9090`）：
   ```bash
   ./build/registry_server
   ./build/registry_rpc_server
   ./build/registry_rpc_client
   ```
3. **发布订阅（Pub/Sub）**（Broker 端口 `7070`）：
   ```bash
   ./build/topic_broker_server
   ./build/topic_subscriber
   ./build/topic_publisher
   ```
4. **PulseConfig 分布式配置中心（含 Web 可视化控制台 + 实时业务热生效演示）**：
   ```bash
   # 一键启动全套服务（注册中心 + 主题广播 + 配置中心 + Web 网关）
   ./apps/config_center/start_demo.sh
   # 然后在浏览器打开：http://localhost:8085
   ```
   也可以单独运行交互式命令行客户端 `./build/config_cli` 或端到端测试 `./build/config_center_test`。

## 最小使用示例

**服务端注册并启动 `Add` 方法：**
```cpp
#include "rpc/server/servers.hpp"

void Add(const Json::Value &req, Json::Value &rsp) {
    rsp = req["num1"].asInt() + req["num2"].asInt();
}

int main() {
    auto desc = rpc::server::MethodBuilder()
                    .setMethodName("Add")
                    .addParam("num1", rpc::server::VType::INTEGRAL)
                    .addParam("num2", rpc::server::VType::INTEGRAL)
                    .setReturnType(rpc::server::VType::INTEGRAL)
                    .setCallback(Add)
                    .build();

    rpc::server::RpcServer server(rpc::Address("127.0.0.1", 9090));
    server.registerMethod(desc);
    server.start();
}
```

**客户端发起同步 / 异步调用：**
```cpp
#include "rpc/client/clients.hpp"

int main() {
    rpc::client::RpcClient client(false, "127.0.0.1", 9090);
    Json::Value params, result;
    params["num1"] = 11;
    params["num2"] = 22;
    if (client.call("Add", params, result)) {
        ILOG("Add result: %d", result.asInt());
    }
}
```
