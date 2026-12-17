#include "rpc/server/servers.hpp"

int main()
{
    auto server = std::make_shared<rpc::server::TopicServer>(7070);
    ILOG("Topic broker server listening on 0.0.0.0:7070");
    server->start();
    return 0;
}
