#include <chrono>
#include <thread>

#include "rpc/client/clients.hpp"

void onMessage(const std::string &key, const std::string &msg)
{
    ILOG("Received topic '%s': %s", key.c_str(), msg.c_str());
}

int main()
{
    auto client = std::make_shared<rpc::client::TopicClient>("127.0.0.1", 7070);
    if (!client->create("news"))
    {
        ELOG("Failed to create topic 'news'!");
        return 1;
    }
    if (!client->subscribe("news", onMessage))
    {
        ELOG("Failed to subscribe to topic 'news'!");
        return 1;
    }
    std::this_thread::sleep_for(std::chrono::seconds(3));
    client->shutdown();
    return 0;
}
