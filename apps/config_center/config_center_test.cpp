#include <atomic>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <iostream>
#include <mutex>
#include <string>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

#include "config_sdk.hpp"
#include "config_server_node.hpp"

#define CHECK(cond)                                                                              \
    do                                                                                           \
    {                                                                                            \
        if (!(cond))                                                                             \
        {                                                                                        \
            std::cerr << "CHECK FAILED at " << __FILE__ << ":" << __LINE__ << ": " #cond << "\n"; \
            std::exit(1);                                                                        \
        }                                                                                        \
    } while (0)

static pid_t spawnProcess(std::function<void()> fn)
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

static void killAndReap(pid_t &pid)
{
    if (pid > 0)
    {
        kill(pid, SIGKILL);
        int status = 0;
        waitpid(pid, &status, 0);
        pid = -1;
    }
}

int main()
{
    const int reg_port = 18180;
    const int broker_port = 17170;
    const int cfg1_port = 19401;
    const int cfg2_port = 19402;
    const std::string persist_file = "/tmp/rpc_config_center_test.json";
    std::remove(persist_file.c_str());

    pid_t reg_pid = spawnProcess([=]() {
        rpc::server::RegistryServer reg(reg_port);
        reg.start();
    });
    pid_t broker_pid = spawnProcess([=]() {
        rpc::server::TopicServer broker(broker_port);
        broker.start();
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(250));

    pid_t cfg1_pid = spawnProcess([=]() {
        config_center::ConfigServerNode node("127.0.0.1", cfg1_port, "127.0.0.1", reg_port,
                                             "127.0.0.1", broker_port, persist_file, 1, 2);
        node.start();
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(300));

    // 1. CRUD + CAS optimistic locking + History + Real-time Hot Push
    std::cout << "[TEST 1] CRUD, CAS optimistic lock, history, and real-time hot push..." << std::endl;
    {
        config_center::ConfigClient admin("127.0.0.1", reg_port, "127.0.0.1", broker_port);
        config_center::ConfigClient watcher("127.0.0.1", reg_port, "127.0.0.1", broker_port);

        std::mutex push_mtx;
        std::condition_variable push_cv;
        bool pushed = false;
        config_center::ConfigChangeEvent last_ev;

        CHECK(watcher.watch("app.timeout", [&](const config_center::ConfigChangeEvent &ev) {
            {
                std::unique_lock<std::mutex> lock(push_mtx);
                last_ev = ev;
                pushed = true;
            }
            push_cv.notify_all();
        }));

        int64_t v1 = 0;
        std::string err;
        CHECK(admin.set("app.timeout", "3000", 0, &v1, &err));
        CHECK(v1 == 1);

        // Wait for real-time push
        {
            std::unique_lock<std::mutex> lock(push_mtx);
            bool ok = push_cv.wait_for(lock, std::chrono::milliseconds(1000), [&]() { return pushed; });
            CHECK(ok);
            CHECK(last_ev.op == "SET" && last_ev.key == "app.timeout" &&
                  last_ev.value == "3000" && last_ev.version == 1);
        }

        // Verify watcher local cache was updated automatically by push
        config_center::CachedConfig cached;
        CHECK(watcher.getCached("app.timeout", cached));
        CHECK(cached.value == "3000" && cached.version == 1);

        // CAS conflict: wrong expected_version (0 instead of 1) must fail
        int64_t v_fail = 0;
        CHECK(!admin.set("app.timeout", "9999", 0, &v_fail, &err));

        // CAS success: expected_version == 1
        int64_t v2 = 0;
        CHECK(admin.set("app.timeout", "5000", 1, &v2, &err));
        CHECK(v2 == 2);

        // History should have 2 entries
        Json::Value hist;
        CHECK(admin.history("app.timeout", hist));
        CHECK(hist.isArray() && hist.size() == 2);
        CHECK(hist[0]["value"].asString() == "3000" && hist[1]["value"].asString() == "5000");

        admin.shutdown();
        watcher.shutdown();
    }
    std::cout << "  PASSED" << std::endl;

    // 2. Local cache fallback when server goes down + Persistence across restart
    std::cout << "[TEST 2] Local cache degradation & Disk persistence across restart..." << std::endl;
    {
        config_center::ConfigClient client("127.0.0.1", reg_port, "127.0.0.1", broker_port);
        client.setTimeout(300);
        client.setMaxRetries(0);

        std::string val;
        int64_t ver = 0;
        bool from_cache = false;
        CHECK(client.get("app.timeout", val, &ver, &from_cache));
        CHECK(val == "5000" && ver == 2 && !from_cache);

        // Kill config server -> client.get() must fall back to local cache
        killAndReap(cfg1_pid);
        std::this_thread::sleep_for(std::chrono::milliseconds(150));

        CHECK(client.get("app.timeout", val, &ver, &from_cache));
        CHECK(val == "5000" && ver == 2 && from_cache);

        // Restart config server pointing to the same persistence file -> state must survive!
        cfg1_pid = spawnProcess([=]() {
            config_center::ConfigServerNode node("127.0.0.1", cfg1_port, "127.0.0.1", reg_port,
                                                 "127.0.0.1", broker_port, persist_file, 1, 2);
            node.start();
        });
        std::this_thread::sleep_for(std::chrono::milliseconds(300));

        CHECK(client.get("app.timeout", val, &ver, &from_cache));
        CHECK(val == "5000" && ver == 2 && !from_cache);
        client.shutdown();
    }
    std::cout << "  PASSED" << std::endl;

    // 3. Multi-node failover
    std::cout << "[TEST 3] Multi-node ConfigServer failover via Registry + Retry..." << std::endl;
    pid_t cfg2_pid = spawnProcess([=]() {
        config_center::ConfigServerNode node("127.0.0.1", cfg2_port, "127.0.0.1", reg_port,
                                             "127.0.0.1", broker_port, persist_file, 1, 2);
        node.start();
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(300));

    {
        config_center::ConfigClient client("127.0.0.1", reg_port, "127.0.0.1", broker_port);
        client.setTimeout(500);
        client.setMaxRetries(2);

        // Kill node 1; requests must fail over cleanly to node 2
        killAndReap(cfg1_pid);
        std::string val;
        int64_t ver = 0;
        bool from_cache = true;
        for (int i = 0; i < 3; ++i)
        {
            CHECK(client.get("app.timeout", val, &ver, &from_cache));
            CHECK(val == "5000" && !from_cache);
        }
        client.shutdown();
    }
    std::cout << "  PASSED" << std::endl;

    killAndReap(cfg1_pid);
    killAndReap(cfg2_pid);
    killAndReap(broker_pid);
    killAndReap(reg_pid);
    std::remove(persist_file.c_str());

    std::cout << "=== ALL CONFIG CENTER E2E TESTS PASSED ===" << std::endl;
    return 0;
}
