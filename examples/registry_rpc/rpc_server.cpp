#include "rpc/server/servers.hpp"

void Add(const Json::Value &req, Json::Value &rsp)
{
    int num1 = req["num1"].asInt();
    int num2 = req["num2"].asInt();
    rsp = num1 + num2;
}

int main()
{
    rpc::server::MethodBuilder builder;
    auto add_desc = builder.setMethodName("Add")
                        .addParam("num1", rpc::server::VType::INTEGRAL)
                        .addParam("num2", rpc::server::VType::INTEGRAL)
                        .setReturnType(rpc::server::VType::INTEGRAL)
                        .setCallback(Add)
                        .build();

    rpc::server::RpcServer server(rpc::Address("127.0.0.1", 9090), true, rpc::Address("127.0.0.1", 8080));
    server.registerMethod(add_desc);
    ILOG("RPC server (with registry) listening on 127.0.0.1:9090");
    server.start();
    return 0;
}
