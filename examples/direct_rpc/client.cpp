#include <chrono>
#include <thread>

#include "rpc/client/clients.hpp"

void onAddResult(const Json::Value &result)
{
    ILOG("[callback] Add result: %d", result.asInt());
}

int main()
{
    rpc::client::RpcClient client(false, "127.0.0.1", 9090);

    Json::Value params, result;
    params["num1"] = 11;
    params["num2"] = 22;
    if (client.call("Add", params, result))
    {
        ILOG("[sync] Add result: %d", result.asInt());
    }

    rpc::client::RpcInvoker::JsonAsyncResponse res_future;
    params["num1"] = 33;
    params["num2"] = 44;
    if (client.call("Add", params, res_future))
    {
        result = res_future.get();
        ILOG("[async] Add result: %d", result.asInt());
    }

    params["num1"] = 55;
    params["num2"] = 66;
    client.call("Add", params, onAddResult);
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    return 0;
}
