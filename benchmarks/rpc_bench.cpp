#define LDEFAULT LERR // Suppress INFO/DEBUG logs during benchmark

#include <algorithm>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <vector>

#ifdef RPC_USE_PULSENET
#include "pulsenet/base/Log.h"
#else
#include <muduo/base/Logging.h>
#endif

#include "rpc/client/clients.hpp"
#include "rpc/server/servers.hpp"

using Clock = std::chrono::steady_clock;

int main(int argc, char *argv[])
{
#ifdef RPC_USE_PULSENET
    pulsenet::SetLogLevel(pulsenet::LogLevel::kError);
#else
    muduo::Logger::setLogLevel(muduo::Logger::ERROR);
#endif

    int client_threads = (argc > 1) ? std::atoi(argv[1]) : 4;
    int reqs_per_thread = (argc > 2) ? std::atoi(argv[2]) : 2500;
    int io_threads = (argc > 3) ? std::atoi(argv[3]) : 2;
    int worker_threads = (argc > 4) ? std::atoi(argv[4]) : 4;
    const int port = 19300;

    pid_t srv = fork();
    if (srv < 0)
    {
        std::cerr << "fork failed!" << std::endl;
        return 1;
    }
    if (srv == 0)
    {
        rpc::server::RpcServer server(rpc::Address("127.0.0.1", port), false, rpc::Address(),
                                      io_threads, worker_threads);
        server.registerTypedMethod("Add", [](int a, int b) { return a + b; });
        server.start();
        _exit(0);
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(300));

    std::atomic<int> success_cnt{0};
    std::atomic<int> fail_cnt{0};
    std::vector<std::vector<double>> per_thread_latencies(static_cast<size_t>(client_threads));

    // Pre-create clients so connect handshake isn't counted in RPC QPS
    std::vector<std::unique_ptr<rpc::client::RpcClient>> clients;
    clients.reserve(static_cast<size_t>(client_threads));
    for (int t = 0; t < client_threads; ++t)
    {
        clients.emplace_back(new rpc::client::RpcClient(false, "127.0.0.1", port));
        clients.back()->setTimeout(5000);
        per_thread_latencies[static_cast<size_t>(t)].reserve(static_cast<size_t>(reqs_per_thread));
    }

    auto bench_start = Clock::now();
    std::vector<std::thread> workers;
    workers.reserve(static_cast<size_t>(client_threads));
    for (int t = 0; t < client_threads; ++t)
    {
        workers.emplace_back([&, t]() {
            auto &cli = *clients[static_cast<size_t>(t)];
            auto &lats = per_thread_latencies[static_cast<size_t>(t)];
            for (int i = 0; i < reqs_per_thread; ++i)
            {
                auto r0 = Clock::now();
                int sum = 0;
                bool ok = cli.callTyped("Add", sum, i, 1);
                auto r1 = Clock::now();
                if (ok && sum == i + 1)
                {
                    success_cnt.fetch_add(1, std::memory_order_relaxed);
                    double us = std::chrono::duration<double, std::micro>(r1 - r0).count();
                    lats.push_back(us);
                }
                else
                {
                    fail_cnt.fetch_add(1, std::memory_order_relaxed);
                }
            }
        });
    }

    for (auto &th : workers)
    {
        th.join();
    }
    auto bench_end = Clock::now();
    double total_sec = std::chrono::duration<double>(bench_end - bench_start).count();

    clients.clear();
    kill(srv, SIGKILL);
    int status = 0;
    waitpid(srv, &status, 0);

    std::vector<double> all_lats;
    all_lats.reserve(static_cast<size_t>(success_cnt.load()));
    double sum_us = 0.0;
    for (const auto &v : per_thread_latencies)
    {
        for (double us : v)
        {
            all_lats.push_back(us);
            sum_us += us;
        }
    }
    std::sort(all_lats.begin(), all_lats.end());

    auto pct = [&all_lats](double p) -> double {
        if (all_lats.empty()) return 0.0;
        size_t idx = static_cast<size_t>(p * static_cast<double>(all_lats.size() - 1));
        return all_lats[idx] / 1000.0; // ms
    };

    int total = client_threads * reqs_per_thread;
    double qps = (total_sec > 0.0) ? (static_cast<double>(success_cnt.load()) / total_sec) : 0.0;
    double avg_ms = all_lats.empty() ? 0.0 : (sum_us / static_cast<double>(all_lats.size())) / 1000.0;

    std::cout << std::fixed << std::setprecision(2);
    std::cout << "=== PulseRPC Benchmark Report [" << rpc::activeTransportName() << "] ===" << std::endl;
    std::cout << "Config      : client_threads=" << client_threads
              << ", reqs/thread=" << reqs_per_thread
              << ", server_io_threads=" << io_threads
              << ", server_worker_threads=" << worker_threads << std::endl;
    std::cout << "Total / OK  : " << total << " / " << success_cnt.load()
              << " (fail=" << fail_cnt.load() << ")" << std::endl;
    std::cout << "Elapsed     : " << total_sec << " s" << std::endl;
    std::cout << "Throughput  : " << qps << " QPS" << std::endl;
    std::cout << "Latency(ms) : avg=" << avg_ms
              << ", P50=" << pct(0.50)
              << ", P95=" << pct(0.95)
              << ", P99=" << pct(0.99) << std::endl;
    return (fail_cnt.load() == 0) ? 0 : 1;
}
