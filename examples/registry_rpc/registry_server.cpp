#include "rpc/server/servers.hpp"

int main()
{
    rpc::server::RegistryServer reg_server(8080);
    ILOG("Registry server listening on 0.0.0.0:8080");
    reg_server.start();
    return 0;
}
