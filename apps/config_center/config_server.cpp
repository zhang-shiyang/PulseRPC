#include <cstdlib>
#include <iostream>
#include <string>

#include "config_server_node.hpp"

int main(int argc, char *argv[])
{
    int port = (argc > 1) ? std::atoi(argv[1]) : 9101;
    std::string persist_file = (argc > 2) ? argv[2] : "config_data.json";
    std::string reg_ip = (argc > 3) ? argv[3] : "127.0.0.1";
    int reg_port = (argc > 4) ? std::atoi(argv[4]) : 8080;
    std::string broker_ip = (argc > 5) ? argv[5] : "127.0.0.1";
    int broker_port = (argc > 6) ? std::atoi(argv[6]) : 7070;

    ILOG("Starting ConfigServer on 127.0.0.1:%d (data=%s, registry=%s:%d, broker=%s:%d)",
         port, persist_file.c_str(), reg_ip.c_str(), reg_port, broker_ip.c_str(), broker_port);

    config_center::ConfigServerNode server("127.0.0.1", port, reg_ip, reg_port, broker_ip, broker_port,
                                           persist_file, 2, 4);
    server.start();
    return 0;
}
