#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <string>
#include <thread>

#include "rpc/client/clients.hpp"
#include "rpc/server/servers.hpp"

#define CHECK(cond)                                                                             \
    do                                                                                          \
    {                                                                                           \
        if (!(cond))                                                                            \
        {                                                                                       \
            std::cerr << "CHECK FAILED at " << __FILE__ << ":" << __LINE__ << ": " #cond "\n"; \
            std::exit(1);                                                                       \
        }                                                                                       \
    } while (0)

static void TestCircuitBreakerStateMachine()
{
    std::cout << "[TEST 1] Three-state CircuitBreaker state transitions (CLOSED -> OPEN -> HALF_OPEN -> CLOSED)...\n";
    rpc::client::CircuitBreakerConfig cfg;
    cfg.enabled = true;
    cfg.failure_threshold = 3;
    cfg.open_timeout_ms = 120;
    cfg.half_open_max_probes = 1;
    cfg.half_open_success_threshold = 2;

    rpc::client::CircuitBreakerRegistry cb(cfg);
    const std::string node = "127.0.0.1:9999";

    CHECK(cb.state(node) == rpc::client::CircuitState::CLOSED);
    CHECK(cb.allowRequest(node));
    cb.recordFailure(node);
    cb.recordFailure(node);
    CHECK(cb.state(node) == rpc::client::CircuitState::CLOSED);

    // 3rd consecutive failure trips CLOSED -> OPEN
    cb.recordFailure(node);
    CHECK(cb.state(node) == rpc::client::CircuitState::OPEN);
    CHECK(!cb.allowRequest(node)); // Fast-fail while OPEN

    // Wait for cooldown -> transitions OPEN -> HALF_OPEN on next request
    std::this_thread::sleep_for(std::chrono::milliseconds(150));
    CHECK(cb.allowRequest(node));
    CHECK(cb.state(node) == rpc::client::CircuitState::HALF_OPEN);
    // Bounded probe: 2nd concurrent probe rejected while 1st in flight
    CHECK(!cb.allowRequest(node));

    // If probe fails -> immediately re-opens to OPEN
    cb.recordFailure(node);
    CHECK(cb.state(node) == rpc::client::CircuitState::OPEN);
    CHECK(!cb.allowRequest(node));

    // Cooldown again -> 2 consecutive probe successes close the circuit
    std::this_thread::sleep_for(std::chrono::milliseconds(150));
    CHECK(cb.allowRequest(node));
    CHECK(cb.state(node) == rpc::client::CircuitState::HALF_OPEN);
    cb.recordSuccess(node);
    CHECK(cb.state(node) == rpc::client::CircuitState::HALF_OPEN);
    CHECK(cb.allowRequest(node));
    cb.recordSuccess(node);
    CHECK(cb.state(node) == rpc::client::CircuitState::CLOSED);
    std::cout << "  PASSED\n";
}

static void TestProtocolHeartbeatAndFastFailCircuit()
{
    std::cout << "[TEST 2] Protocol-level RPC Heartbeat (REQ_HEARTBEAT/RSP_HEARTBEAT) + End-to-End Circuit Breaker...\n";
    const int kPort = 19555;
    pid_t srv_pid = fork();
    if (srv_pid == 0)
    {
        rpc::server::RpcServer srv(rpc::Address("127.0.0.1", kPort), false, rpc::Address(), 1, 2);
        srv.registerTypedMethod("Echo", [](const std::string &s) -> std::string {
            return "echo:" + s;
        });
        srv.registerTypedMethod("SlowOp", [](int sleep_ms) -> int {
            std::this_thread::sleep_for(std::chrono::milliseconds(sleep_ms));
            return sleep_ms;
        });
        srv.start();
        _exit(0);
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(300));

    rpc::client::RpcClient client(false, "127.0.0.1", kPort);
    rpc::client::CircuitBreakerConfig cb_cfg;
    cb_cfg.enabled = true;
    cb_cfg.failure_threshold = 2;
    cb_cfg.open_timeout_ms = 250;
    cb_cfg.half_open_max_probes = 1;
    cb_cfg.half_open_success_threshold = 1;
    client.setCircuitBreakerConfig(cb_cfg);
    client.setTimeout(150);

    // 2a. Protocol-level heartbeat probe succeeds
    CHECK(client.ping(1000));
    std::string out;
    CHECK(client.callTyped("Echo", out, std::string("pulse")));
    CHECK(out == "echo:pulse");

    // 2b. Background heartbeat runs cleanly
    client.startHeartbeat(100, 500);
    std::this_thread::sleep_for(std::chrono::milliseconds(250));
    client.stopHeartbeat();

    // 2c. Trigger 2 timeouts -> trip circuit breaker to OPEN -> verify sub-millisecond fast-fail
    int dummy = 0;
    CHECK(!client.callTyped("SlowOp", dummy, 350));
    CHECK(!client.callTyped("SlowOp", dummy, 350));
    CHECK(client.circuitState("direct") == rpc::client::CircuitState::OPEN);

    auto t0 = std::chrono::steady_clock::now();
    CHECK(!client.callTyped("Echo", out, std::string("fast_fail")));
    auto fast_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                       std::chrono::steady_clock::now() - t0)
                       .count();
    CHECK(fast_ms < 50); // Must fast-fail immediately without hitting network/timeout!

    // 2d. After cooldown, HALF_OPEN probe succeeds and closes circuit back to CLOSED
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    client.setTimeout(1000);
    CHECK(client.callTyped("Echo", out, std::string("recovered")));
    CHECK(out == "echo:recovered");
    CHECK(client.circuitState("direct") == rpc::client::CircuitState::CLOSED);

    kill(srv_pid, SIGKILL);
    waitpid(srv_pid, nullptr, 0);
    std::cout << "  PASSED\n";
}

int main()
{
    TestCircuitBreakerStateMachine();
    TestProtocolHeartbeatAndFastFailCircuit();
    std::cout << "=== ALL PULSE-RPC RESILIENCE (CIRCUIT BREAKER + HEARTBEAT) TESTS PASSED ===\n";
    return 0;
}
