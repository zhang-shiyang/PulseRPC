#include "rpc/client/clients.hpp"

int main()
{
    auto client = std::make_shared<rpc::client::TopicClient>("127.0.0.1", 7070);
    if (!client->create("news"))
    {
        ELOG("Failed to create topic 'news'!");
        return 1;
    }
    for (int i = 0; i < 5; ++i)
    {
        client->publish("news", "Hello Topic #" + std::to_string(i));
    }
    client->shutdown();
    return 0;
}
