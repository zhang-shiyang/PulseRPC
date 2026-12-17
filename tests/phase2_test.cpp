#include <chrono>
#include <csignal>
#include <cstdlib>
#include <iostream>
#include <set>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <vector>

#include "rpc/client/clients.hpp"
#include "rpc/server/servers.hpp"

#define CHECK(cond)                                                                              \
    do                                                                                           \
    {                                                                                            \
        if (!(cond))                                                                             \
        {                                                                                        \
            std::cerr << "CHECK FAILED at " << __FILE__ << ":" << __LINE__ << ": " #cond << "\n"; \
            std::exit(1);                                                                        \
        }                                                                                        \
    } while (0)

using Clock = std::chrono::steady_clock;

static pid_t spawnServerProcess(std::function<void()> fn)
{
    pid_t pid = fork();
    CHECK(pid >= 0);
    if (pid == 0)
    {
        fn();
        _exit(0);
    }
    return pid;
}

static void killAndReap(pid_t pid)
{
    if (pid > 0)
    {
        kill(pid, SIGKILL);
        int status = 0;
        waitpid(pid, &status, 0);
    }
}

static void testLoadBalancers()
{
    std::cout << "[TEST 1] LoadBalancer strategies (RoundRobin / Random / ConsistentHash)..." << std::endl;
    std::vector<rpc::Address> hosts = {
        {"127.0.0.1", 9101},
        {"127.0.0.1", 9102},
        {"127.0.0.1", 9103}};

    // RoundRobin
    rpc::client::HostPool rr_pool(hosts, rpc::client::LoadBalanceStrategy::ROUND_ROBIN);
    rpc::Address h1, h2, h3, h4;
    CHECK(rr_pool.chooseHost(h1) && rr_pool.chooseHost(h2) && rr_pool.chooseHost(h3) && rr_pool.chooseHost(h4));
    CHECK(h1 == hosts[0] && h2 == hosts[1] && h3 == hosts[2] && h4 == hosts[0]);

    // Random
    rpc::client::HostPool rand_pool(hosts, rpc::client::LoadBalanceStrategy::RANDOM);
    std::set<int> seen_ports;
    for (int i = 0; i < 30; ++i)
    {
        rpc::Address h;
        CHECK(rand_pool.chooseHost(h));
        seen_ports.insert(h.second);
    }
    CHECK(seen_ports.size() >= 2);

    // ConsistentHash
    rpc::client::HostPool ch_pool(hosts, rpc::client::LoadBalanceStrategy::CONSISTENT_HASH);
    rpc::Address first;
    CHECK(ch_pool.chooseHost(first, "user-session-42"));
    for (int i = 0; i < 20; ++i)
    {
        rpc::Address again;
        CHECK(ch_pool.chooseHost(again, "user-session-42"));
        CHECK(again == first);
    }
    std::cout << "  PASSED" << std::endl;
}

static void testTimeoutAndWorkerPool()
{
    std::cout << "[TEST 2] Request timeout & Server worker ThreadPool concurrency..." << std::endl;
    const int port = 19091;
    pid_t srv = spawnServerProcess([port]() {
        auto slow_add = rpc::server::MethodBuilder()
                            .setMethodName("SlowAdd")
                            .addParam("num1", rpc::server::VType::INTEGRAL)
                            .addParam("num2", rpc::server::VType::INTEGRAL)
                            .addParam("sleep_ms", rpc::server::VType::INTEGRAL)
                            .setReturnType(rpc::server::VType::INTEGRAL)
                            .setCallback([](const Json::Value &req, Json::Value &rsp) {
                                int ms = req["sleep_ms"].asInt();
                                std::this_thread::sleep_for(std::chrono::milliseconds(ms));
                                rsp = req["num1"].asInt() + req["num2"].asInt();
                            })
                            .build();

        rpc::server::RpcServer server(rpc::Address("127.0.0.1", port), false, rpc::Address(), 1, 4);
        server.registerMethod(slow_add);
        server.start();
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(250));

    // 2a. Timeout test
    {
        rpc::client::RpcClient client(false, "127.0.0.1", port);
        client.setTimeout(150);
        Json::Value params, result;
        params["num1"] = 10;
        params["num2"] = 20;
        params["sleep_ms"] = 500;

        auto t0 = Clock::now();
        bool ok = client.call("SlowAdd", params, result);
        auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - t0).count();
        CHECK(!ok);
        CHECK(elapsed_ms >= 130 && elapsed_ms < 450);
        CHECK(client.pendingCallCount() == 0);
        std::cout << "  Timeout triggered cleanly in " << elapsed_ms << " ms (pending=0)" << std::endl;
    }

    // 2b. Parallel worker pool test (4 concurrent 200ms requests should finish in ~200-400ms, not 800ms)
    {
        rpc::client::RpcClient client(false, "127.0.0.1", port);
        client.setTimeout(2000);
        std::vector<rpc::client::RpcInvoker::JsonAsyncResponse> futures(4);
        auto t0 = Clock::now();
        for (int i = 0; i < 4; ++i)
        {
            Json::Value params;
            params["num1"] = i;
            params["num2"] = 100;
            params["sleep_ms"] = 200;
            CHECK(client.call("SlowAdd", params, futures[i]));
        }
        for (int i = 0; i < 4; ++i)
        {
            Json::Value res = futures[i].get();
            CHECK(res.asInt() == 100 + i);
        }
        auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - t0).count();
        CHECK(elapsed_ms < 500);
        CHECK(client.pendingCallCount() == 0);
        std::cout << "  4 concurrent 200ms RPCs finished in " << elapsed_ms << " ms via worker ThreadPool" << std::endl;
    }

    killAndReap(srv);
    std::cout << "  PASSED" << std::endl;
}

static void testDisconnectCleanup()
{
    std::cout << "[TEST 3] Sudden server crash wakes up pending calls with zero leak..." << std::endl;
    const int port = 19092;
    pid_t srv = spawnServerProcess([port]() {
        auto hang_method = rpc::server::MethodBuilder()
                               .setMethodName("Hang")
                               .setReturnType(rpc::server::VType::INTEGRAL)
                               .setCallback([](const Json::Value &, Json::Value &rsp) {
                                   std::this_thread::sleep_for(std::chrono::seconds(5));
                                   rsp = 1;
                               })
                               .build();

        rpc::server::RpcServer server(rpc::Address("127.0.0.1", port), false, rpc::Address(), 1, 2);
        server.registerMethod(hang_method);
        server.start();
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(250));

    rpc::client::RpcClient client(false, "127.0.0.1", port);
    client.setTimeout(5000);

    std::thread killer([srv]() {
        std::this_thread::sleep_for(std::chrono::milliseconds(150));
        killAndReap(srv);
    });

    Json::Value params(Json::objectValue), result;
    auto t0 = Clock::now();
    bool ok = client.call("Hang", params, result);
    auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - t0).count();
    killer.join();

    CHECK(!ok);
    CHECK(elapsed_ms < 1000);
    CHECK(client.pendingCallCount() == 0);
    std::cout << "  Pending call woken up on disconnect in " << elapsed_ms << " ms (pending=0)" << std::endl;
    std::cout << "  PASSED" << std::endl;
}

static void testFailoverRetry()
{
    std::cout << "[TEST 4] Multi-node discovery + automatic failover retry..." << std::endl;
    const int reg_port = 18080;
    const int node1_port = 19101;
    const int node2_port = 19102;

    pid_t reg_srv = spawnServerProcess([reg_port]() {
        rpc::server::RegistryServer reg(reg_port);
        reg.start();
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    auto run_node = [reg_port](int port, const std::string &tag) {
        auto who = rpc::server::MethodBuilder()
                       .setMethodName("WhoAmI")
                       .setReturnType(rpc::server::VType::STRING)
                       .setCallback([tag](const Json::Value &, Json::Value &rsp) { rsp = tag; })
                       .build();
        rpc::server::RpcServer server(rpc::Address("127.0.0.1", port), true, rpc::Address("127.0.0.1", reg_port));
        server.registerMethod(who);
        server.start();
    };

    pid_t node1 = spawnServerProcess([=]() { run_node(node1_port, "node1"); });
    pid_t node2 = spawnServerProcess([=]() { run_node(node2_port, "node2"); });
    std::this_thread::sleep_for(std::chrono::milliseconds(300));

    {
        rpc::client::RpcClient client(true, "127.0.0.1", reg_port, rpc::client::LoadBalanceStrategy::ROUND_ROBIN);
        client.setTimeout(500);
        client.setMaxRetries(2);

        Json::Value params(Json::objectValue), res1, res2;
        CHECK(client.call("WhoAmI", params, res1));
        CHECK(client.call("WhoAmI", params, res2));
        CHECK(res1.asString() != res2.asString());

        // Kill node1 and immediately issue calls; retry + offline notification should route to node2.
        killAndReap(node1);
        node1 = -1;
        for (int i = 0; i < 4; ++i)
        {
            Json::Value res;
            CHECK(client.call("WhoAmI", params, res));
            CHECK(res.asString() == "node2");
        }
    }

    killAndReap(node1);
    killAndReap(node2);
    killAndReap(reg_srv);
    std::cout << "  PASSED" << std::endl;
}

int main()
{
    testLoadBalancers();
    testTimeoutAndWorkerPool();
    testDisconnectCleanup();
    testFailoverRetry();
    std::cout << "=== ALL PHASE 2 TESTS PASSED ===" << std::endl;
    return 0;
}
