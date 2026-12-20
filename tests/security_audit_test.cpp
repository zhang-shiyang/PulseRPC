#include <arpa/inet.h>
#include <atomic>
#include <chrono>
#include <climits>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <future>
#include <iostream>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "rpc/client/clients.hpp"
#include "rpc/common/thread_pool.hpp"
#include "rpc/protocol/lv_codec.hpp"
#include "rpc/server/servers.hpp"

#define CHECK(cond)                                                                                \
    do                                                                                             \
    {                                                                                              \
        if (!(cond))                                                                               \
        {                                                                                          \
            std::cerr << "[FAIL] " << __FILE__ << ":" << __LINE__ << " (" << #cond << ")\n";       \
            std::exit(1);                                                                          \
        }                                                                                          \
    } while (0)

namespace
{
    class MockBuffer : public rpc::BaseBuffer
    {
    public:
        void append(const std::string &data)
        {
            _data.append(data);
        }

        size_t readableSize() override
        {
            return _data.size();
        }

        int32_t peekInt32() override
        {
            int32_t net_val = 0;
            std::memcpy(&net_val, _data.data(), sizeof(net_val));
            return static_cast<int32_t>(ntohl(static_cast<uint32_t>(net_val)));
        }

        void retrieveInt32() override
        {
            _data.erase(0, sizeof(int32_t));
        }

        int32_t readInt32() override
        {
            int32_t val = peekInt32();
            retrieveInt32();
            return val;
        }

        std::string retrieveAsString(size_t len) override
        {
            std::string out = _data.substr(0, len);
            _data.erase(0, len);
            return out;
        }

    private:
        std::string _data;
    };

    std::string buildRawFrame(int32_t mtype, const std::string &id, const std::string &body)
    {
        int32_t total_len = static_cast<int32_t>(8 + id.size() + body.size());
        int32_t n_total = static_cast<int32_t>(htonl(static_cast<uint32_t>(total_len)));
        int32_t n_mtype = static_cast<int32_t>(htonl(static_cast<uint32_t>(mtype)));
        int32_t n_idlen = static_cast<int32_t>(htonl(static_cast<uint32_t>(id.size())));

        std::string frame;
        frame.append(reinterpret_cast<const char *>(&n_total), 4);
        frame.append(reinterpret_cast<const char *>(&n_mtype), 4);
        frame.append(reinterpret_cast<const char *>(&n_idlen), 4);
        frame.append(id);
        frame.append(body);
        return frame;
    }

    void testNonObjectJsonAndMalformedServiceResponse()
    {
        std::cout << "[TEST 1] Non-object JSON & malformed ServiceResponse defense..." << std::endl;
        rpc::LVProtocol proto;
        std::vector<std::string> bad_payloads = {"[1, 2, 3]", "\"hello\"", "12345", "true", "null"};

        for (const auto &payload : bad_payloads)
        {
            auto buf = std::make_shared<MockBuffer>();
            buf->append(buildRawFrame(static_cast<int32_t>(rpc::MType::REQ_RPC), "req-1", payload));
            CHECK(proto.canProcessed(buf));
            rpc::BaseMessage::ptr msg;
            CHECK(!proto.onMessage(buf, msg));
        }

        // Malformed ServiceResponse where host array contains non-object elements
        auto buf = std::make_shared<MockBuffer>();
        std::string bad_hosts_rsp =
            std::string(R"({"rcode":0,"optype":)") +
            std::to_string(static_cast<int>(rpc::ServiceOptype::SERVICE_DISCOVER)) +
            R"(,"method":"Add","host":[123,{"ip":"127.0.0.1"}]})";
        buf->append(buildRawFrame(static_cast<int32_t>(rpc::MType::RSP_SERVICE), "req-2", bad_hosts_rsp));
        CHECK(proto.canProcessed(buf));
        rpc::BaseMessage::ptr msg;
        CHECK(!proto.onMessage(buf, msg));
        std::cout << "  PASS" << std::endl;
    }

    void testInt32MinIdlenOverflowAndOversizedSerialize()
    {
        std::cout << "[TEST 2] INT32_MIN idlen overflow & oversized frame serialize defense..." << std::endl;
        rpc::LVProtocol proto;

        // Frame with total_len = 20, mtype = REQ_RPC, idlen = INT32_MIN
        auto buf = std::make_shared<MockBuffer>();
        int32_t n_total = static_cast<int32_t>(htonl(20u));
        int32_t n_mtype = static_cast<int32_t>(htonl(static_cast<uint32_t>(rpc::MType::REQ_RPC)));
        int32_t n_idlen = static_cast<int32_t>(htonl(static_cast<uint32_t>(INT32_MIN)));
        std::string raw;
        raw.append(reinterpret_cast<const char *>(&n_total), 4);
        raw.append(reinterpret_cast<const char *>(&n_mtype), 4);
        raw.append(reinterpret_cast<const char *>(&n_idlen), 4);
        raw.append(12, 'A');
        buf->append(raw);
        CHECK(proto.canProcessed(buf));
        rpc::BaseMessage::ptr msg;
        CHECK(!proto.onMessage(buf, msg));

        // Oversized (> 1MB) message must be rejected by serialize()
        auto big_req = rpc::MessageFactory::create<rpc::RpcRequest>();
        big_req->setId("big-1");
        big_req->setMType(rpc::MType::REQ_RPC);
        big_req->setMethod("Upload");
        Json::Value params(Json::objectValue);
        params["blob"] = std::string((1u << 20) + 128, 'X');
        big_req->setParams(params);
        std::string serialized = proto.serialize(big_req);
        CHECK(serialized.empty());
        std::cout << "  PASS" << std::endl;
    }

    void testBoundedThreadPoolBackpressure()
    {
        std::cout << "[TEST 3] ThreadPool bounded queue backpressure..." << std::endl;
        rpc::ThreadPool pool(1, 2);

        std::promise<void> gate;
        std::shared_future<void> gate_fut = gate.get_future().share();
        std::atomic<int> started(0);
        std::atomic<int> completed(0);

        CHECK(pool.enqueue([&]() {
            started.fetch_add(1);
            gate_fut.wait();
            completed.fetch_add(1);
        }));

        // Wait until the single worker picks up the blocking task
        while (started.load() == 0)
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }

        // Fill queue to capacity (2)
        CHECK(pool.enqueue([&]() { completed.fetch_add(1); }));
        CHECK(pool.enqueue([&]() { completed.fetch_add(1); }));
        // 3rd queued task must be rejected immediately
        CHECK(!pool.enqueue([&]() { completed.fetch_add(1); }));

        gate.set_value();
        pool.stop();
        CHECK(completed.load() == 3);
        std::cout << "  PASS" << std::endl;
    }

    void testServerExceptionIsolationAndCallbackTimeout()
    {
        std::cout << "[TEST 4] Server exception isolation & callback timeout notification..." << std::endl;
        const int port = 19231;

        auto server = std::make_shared<rpc::server::RpcServer>(
            rpc::Address{"127.0.0.1", port}, false, rpc::Address(), 1, 2);
        server->registerTypedMethod("Boom", [](int x) -> int {
            if (x == 0)
            {
                throw std::runtime_error("intentional handler exception");
            }
            return x * 2;
        });
        server->registerTypedMethod("Slow", [](int ms) -> int {
            std::this_thread::sleep_for(std::chrono::milliseconds(ms));
            return ms;
        });
        server->registerTypedMethod("BigReply", []() -> std::string {
            return std::string((1u << 20) + 128, 'Y');
        });
        server->registerTypedMethod("GetArray", []() -> Json::Value {
            Json::Value arr(Json::arrayValue);
            arr.append(1);
            arr.append(2);
            return arr;
        });
        std::atomic<int> void_hits(0);
        server->registerTypedMethod("Notify", [&void_hits](uint32_t v) {
            void_hits.fetch_add(static_cast<int>(v));
        });

        std::thread([server]() { server->start(); }).detach();
        std::this_thread::sleep_for(std::chrono::milliseconds(200));

        rpc::client::RpcClient client(false, "127.0.0.1", port);
        client.setTimeout(150);

        // 1. Trigger handler exception -> must fail gracefully without killing server
        int out = 0;
        CHECK(!client.callTyped<int>("Boom", out, 0));

        // 2. Subsequent normal call on the same server must succeed
        CHECK(client.callTyped<int>("Boom", out, 21));
        CHECK(out == 42);

        // 2b. Void return, uint32_t arg, and Json::Value array return
        CHECK(client.callTypedVoid("Notify", static_cast<uint32_t>(7)));
        CHECK(void_hits.load() == 7);
        Json::Value arr_out;
        CHECK(client.callTyped<Json::Value>("GetArray", arr_out));
        CHECK(arr_out.isArray() && arr_out.size() == 2 && arr_out[1].asInt() == 2);

        // 2c. Oversized request (> 1MB) & oversized server reply (> 1MB) must fail fast without hanging
        client.setTimeout(3000);
        {
            auto t0 = std::chrono::steady_clock::now();
            Json::Value big_params = rpc::packTypedParams(std::string((1u << 20) + 128, 'Z'));
            Json::Value unused;
            CHECK(!client.call("Boom", big_params, unused));
            auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                          std::chrono::steady_clock::now() - t0)
                          .count();
            CHECK(ms < 500);
            CHECK(client.pendingCallCount() == 0);
        }
        {
            auto t0 = std::chrono::steady_clock::now();
            std::string big_out;
            CHECK(!client.callTyped<std::string>("BigReply", big_out));
            auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                          std::chrono::steady_clock::now() - t0)
                          .count();
            CHECK(ms < 500);
            CHECK(client.pendingCallCount() == 0);
        }

        // 2d. User callback throwing exception must not terminate client I/O thread
        {
            std::mutex exc_mtx;
            std::condition_variable exc_cv;
            bool exc_ran = false;
            CHECK(client.call("Boom", rpc::packTypedParams(5), [&](const Json::Value &) {
                {
                    std::unique_lock<std::mutex> lock(exc_mtx);
                    exc_ran = true;
                }
                exc_cv.notify_all();
                throw std::runtime_error("user callback boom");
            }));
            std::unique_lock<std::mutex> lock(exc_mtx);
            CHECK(exc_cv.wait_for(lock, std::chrono::milliseconds(1000), [&]() { return exc_ran; }));
        }

        // 3. Callback RPC timeout must invoke callback with null Json::Value instead of hanging
        client.setTimeout(150);
        std::mutex cb_mtx;
        std::condition_variable cb_cv;
        bool cb_called = false;
        bool cb_was_null = false;

        Json::Value slow_params = rpc::packTypedParams(400);
        CHECK(client.call("Slow", slow_params, [&](const Json::Value &res) {
            std::unique_lock<std::mutex> lock(cb_mtx);
            cb_called = true;
            cb_was_null = res.isNull();
            cb_cv.notify_all();
        }));

        {
            std::unique_lock<std::mutex> lock(cb_mtx);
            bool notified = cb_cv.wait_for(lock, std::chrono::milliseconds(1000), [&]() { return cb_called; });
            CHECK(notified);
            CHECK(cb_was_null);
        }

        std::cout << "  PASS" << std::endl;
    }

    void testConcurrentColdStartDiscoveryRpc()
    {
        std::cout << "[TEST 5] Concurrent cold-start RpcClient connection deduplication..." << std::endl;
        const int reg_port = 19232;
        const int rpc_port = 19233;

        auto reg_server = std::make_shared<rpc::server::RegistryServer>(reg_port, 1);
        std::thread([reg_server]() { reg_server->start(); }).detach();
        std::this_thread::sleep_for(std::chrono::milliseconds(200));

        auto rpc_server = std::make_shared<rpc::server::RpcServer>(
            rpc::Address{"127.0.0.1", rpc_port}, true, rpc::Address{"127.0.0.1", reg_port}, 1, 4);
        rpc_server->registerTypedMethod("Add", [](int a, int b) -> int { return a + b; });
        std::thread([rpc_server]() { rpc_server->start(); }).detach();
        std::this_thread::sleep_for(std::chrono::milliseconds(200));

        rpc::client::RpcClient client(true, "127.0.0.1", reg_port);
        client.setTimeout(3000);

        constexpr int kThreads = 8;
        std::atomic<int> ready(0);
        std::atomic<bool> go(false);
        std::atomic<int> ok_count(0);

        std::vector<std::thread> workers;
        for (int i = 0; i < kThreads; ++i)
        {
            workers.emplace_back([&, i]() {
                ready.fetch_add(1);
                while (!go.load())
                {
                    std::this_thread::yield();
                }
                int sum = 0;
                if (client.callTyped<int>("Add", sum, i, 100) && sum == i + 100)
                {
                    ok_count.fetch_add(1);
                }
            });
        }

        while (ready.load() < kThreads)
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        go.store(true);

        for (auto &t : workers)
        {
            t.join();
        }
        CHECK(ok_count.load() == kThreads);
        CHECK(client.pendingCallCount() == 0);
        std::cout << "  PASS (" << ok_count.load() << "/" << kThreads << " concurrent cold-start calls succeeded)"
                  << std::endl;
    }
} // namespace

int main()
{
    testNonObjectJsonAndMalformedServiceResponse();
    testInt32MinIdlenOverflowAndOversizedSerialize();
    testBoundedThreadPoolBackpressure();
    testServerExceptionIsolationAndCallbackTimeout();
    testConcurrentColdStartDiscoveryRpc();
    std::cout << "\nALL SECURITY & CONCURRENCY AUDIT TESTS PASSED!" << std::endl;
    std::_Exit(0);
}
