#include <arpa/inet.h>
#include <chrono>
#include <cmath>
#include <csignal>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <string>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

#include "rpc/client/clients.hpp"
#include "rpc/protocol/lv_codec.hpp"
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

// Simple in-memory BaseBuffer for deterministic LVProtocol codec unit testing.
class MemoryBuffer : public rpc::BaseBuffer
{
public:
    void append(const void *data, size_t len)
    {
        _data.append(reinterpret_cast<const char *>(data), len);
    }

    void appendInt32(int32_t host_val)
    {
        int32_t net_val = htonl(host_val);
        append(&net_val, sizeof(net_val));
    }

    size_t readableSize() override { return _data.size() - _offset; }

    int32_t peekInt32() override
    {
        int32_t net_val = 0;
        std::memcpy(&net_val, _data.data() + _offset, sizeof(net_val));
        return ntohl(net_val);
    }

    void retrieveInt32() override { _offset += sizeof(int32_t); }

    int32_t readInt32() override
    {
        int32_t val = peekInt32();
        retrieveInt32();
        return val;
    }

    std::string retrieveAsString(size_t len) override
    {
        std::string out = _data.substr(_offset, len);
        _offset += len;
        return out;
    }

private:
    std::string _data;
    size_t _offset = 0;
};

static void testLvCodecValidation()
{
    std::cout << "[TEST 1] LVProtocol normal roundtrip & malformed frame defense..." << std::endl;
    rpc::LVProtocol codec;

    // 1a. Normal roundtrip
    auto req = rpc::MessageFactory::create<rpc::RpcRequest>();
    req->setId("req-1001");
    req->setMType(rpc::MType::REQ_RPC);
    req->setMethod("Add");
    Json::Value params;
    params["arg0"] = 3;
    params["arg1"] = 4;
    req->setParams(params);

    std::string wire = codec.serialize(req);
    auto buf = std::make_shared<MemoryBuffer>();
    buf->append(wire.data(), wire.size());
    CHECK(codec.canProcessed(buf));

    rpc::BaseMessage::ptr decoded;
    CHECK(codec.onMessage(buf, decoded));
    auto decoded_req = std::dynamic_pointer_cast<rpc::RpcRequest>(decoded);
    CHECK(decoded_req && decoded_req->rid() == "req-1001" && decoded_req->method() == "Add");
    CHECK(decoded_req->params()["arg0"].asInt() == 3);

    // 1b. Negative total_len rejected safely
    auto bad1 = std::make_shared<MemoryBuffer>();
    bad1->appendInt32(-10);
    bad1->appendInt32(0);
    bad1->appendInt32(0);
    CHECK(codec.canProcessed(bad1));
    rpc::BaseMessage::ptr out;
    CHECK(!codec.onMessage(bad1, out));

    // 1c. Oversized idlen (body_len < 0) rejected safely
    auto bad2 = std::make_shared<MemoryBuffer>();
    bad2->appendInt32(16);
    bad2->appendInt32(static_cast<int32_t>(rpc::MType::REQ_RPC));
    bad2->appendInt32(100); // > total_len - 8
    bad2->append("12345678", 8);
    CHECK(codec.canProcessed(bad2));
    CHECK(!codec.onMessage(bad2, out));

    // 1d. Error RpcResponse with null result passes check()
    auto err_rsp = rpc::MessageFactory::create<rpc::RpcResponse>();
    err_rsp->setId("req-1002");
    err_rsp->setMType(rpc::MType::RSP_RPC);
    err_rsp->setRCode(rpc::RCode::RCODE_NOT_FOUND_SERVICE);
    err_rsp->setResult(Json::Value());
    std::string err_wire = codec.serialize(err_rsp);
    auto err_buf = std::make_shared<MemoryBuffer>();
    err_buf->append(err_wire.data(), err_wire.size());
    CHECK(codec.onMessage(err_buf, out));
    auto decoded_err = std::dynamic_pointer_cast<rpc::RpcResponse>(out);
    CHECK(decoded_err && decoded_err->rcode() == rpc::RCode::RCODE_NOT_FOUND_SERVICE);

    std::cout << "  PASSED" << std::endl;
}

static int multiply(int a, int b)
{
    return a * b;
}

static void testTypedRpc()
{
    std::cout << "[TEST 2] Typed C++11 RPC registration, invocation, and type-mismatch rejection..." << std::endl;
    const int port = 19201;
    pid_t pid = fork();
    CHECK(pid >= 0);
    if (pid == 0)
    {
        rpc::server::RpcServer server(rpc::Address("127.0.0.1", port), false, rpc::Address(), 1, 2);
        server.registerTypedMethod("Multiply", multiply);
        server.registerTypedMethod("Concat", [](const std::string &a, const std::string &b) {
            return a + "-" + b;
        });
        server.registerTypedMethod("Ping", []() { return std::string("pong"); });
        server.registerTypedMethod("IsPositive", [](double x) { return x > 0.0; });
        server.start();
        _exit(0);
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(250));

    {
        rpc::client::RpcClient client(false, "127.0.0.1", port);

        int prod = 0;
        CHECK(client.callTyped("Multiply", prod, 6, 7));
        CHECK(prod == 42);

        std::string joined;
        CHECK(client.callTyped("Concat", joined, "hello", "rpc"));
        CHECK(joined == "hello-rpc");

        std::string pong;
        CHECK(client.callTyped("Ping", pong));
        CHECK(pong == "pong");

        bool pos = false;
        CHECK(client.callTyped("IsPositive", pos, 3.14));
        CHECK(pos == true);

        // Wrong argument type should be rejected by server parameter validation
        int bad_prod = 0;
        CHECK(!client.callTyped("Multiply", bad_prod, "not-an-int", 7));
    }

    kill(pid, SIGKILL);
    int status = 0;
    waitpid(pid, &status, 0);
    std::cout << "  PASSED" << std::endl;
}

int main()
{
    testLvCodecValidation();
    testTypedRpc();
    std::cout << "=== ALL PHASE 3 TESTS PASSED ===" << std::endl;
    return 0;
}
