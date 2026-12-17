#include <cstdlib>
#include <iostream>
#include <sstream>
#include <string>

#include "config_sdk.hpp"

static void printHelp()
{
    std::cout << "Available commands:\n"
              << "  set <key> <value> [expected_version]  - Set config (optional CAS version)\n"
              << "  get <key>                             - Get config (falls back to cache if offline)\n"
              << "  del <key>                             - Delete config\n"
              << "  list [prefix]                         - List all configs (optional prefix)\n"
              << "  history <key>                         - Show change history of key\n"
              << "  watch <key>                           - Watch real-time updates for key\n"
              << "  watchall                              - Watch all config changes\n"
              << "  help                                  - Show this help\n"
              << "  quit                                  - Exit CLI\n";
}

int main(int argc, char *argv[])
{
    std::string reg_ip = (argc > 1) ? argv[1] : "127.0.0.1";
    int reg_port = (argc > 2) ? std::atoi(argv[2]) : 8080;
    std::string broker_ip = (argc > 3) ? argv[3] : "127.0.0.1";
    int broker_port = (argc > 4) ? std::atoi(argv[4]) : 7070;

    config_center::ConfigClient client(reg_ip, reg_port, broker_ip, broker_port);
    std::cout << "Connected to ConfigCenter (registry=" << reg_ip << ":" << reg_port
              << ", broker=" << broker_ip << ":" << broker_port << "). Type 'help' for usage.\n";

    std::string line;
    while (true)
    {
        std::cout << "cfg> " << std::flush;
        if (!std::getline(std::cin, line))
        {
            break;
        }
        std::istringstream iss(line);
        std::string cmd;
        if (!(iss >> cmd))
        {
            continue;
        }
        if (cmd == "quit" || cmd == "exit")
        {
            break;
        }
        else if (cmd == "help")
        {
            printHelp();
        }
        else if (cmd == "set")
        {
            std::string key, value;
            int64_t expected_ver = -1;
            if (!(iss >> key >> value))
            {
                std::cout << "Usage: set <key> <value> [expected_version]\n";
                continue;
            }
            iss >> expected_ver;
            int64_t new_ver = 0;
            std::string err;
            if (client.set(key, value, expected_ver, &new_ver, &err))
            {
                std::cout << "OK (version=" << new_ver << ")\n";
            }
            else
            {
                std::cout << "ERROR: " << err << "\n";
            }
        }
        else if (cmd == "get")
        {
            std::string key, value;
            if (!(iss >> key))
            {
                std::cout << "Usage: get <key>\n";
                continue;
            }
            int64_t ver = 0;
            bool from_cache = false;
            if (client.get(key, value, &ver, &from_cache))
            {
                std::cout << key << " = " << value << " (version=" << ver
                          << (from_cache ? ", CACHED_FALLBACK" : "") << ")\n";
            }
            else
            {
                std::cout << "(not found)\n";
            }
        }
        else if (cmd == "del")
        {
            std::string key;
            if (!(iss >> key))
            {
                std::cout << "Usage: del <key>\n";
                continue;
            }
            std::cout << (client.del(key) ? "OK\n" : "NOT FOUND / FAILED\n");
        }
        else if (cmd == "list")
        {
            std::string prefix;
            iss >> prefix;
            Json::Value items;
            if (!client.list(prefix, items) || !items.isArray())
            {
                std::cout << "ERROR: list failed\n";
                continue;
            }
            if (items.empty())
            {
                std::cout << "(empty)\n";
            }
            for (Json::ArrayIndex i = 0; i < items.size(); ++i)
            {
                std::cout << "  " << items[i]["key"].asString() << " = " << items[i]["value"].asString()
                          << "  (v" << items[i]["version"].asInt64() << ", "
                          << items[i]["updated_at"].asString() << ")\n";
            }
        }
        else if (cmd == "history")
        {
            std::string key;
            if (!(iss >> key))
            {
                std::cout << "Usage: history <key>\n";
                continue;
            }
            Json::Value recs;
            if (!client.history(key, recs) || !recs.isArray())
            {
                std::cout << "ERROR: history failed\n";
                continue;
            }
            if (recs.empty())
            {
                std::cout << "(no history)\n";
            }
            for (Json::ArrayIndex i = 0; i < recs.size(); ++i)
            {
                std::cout << "  v" << recs[i]["version"].asInt64() << " [" << recs[i]["op"].asString()
                          << "] value=\"" << recs[i]["value"].asString() << "\" @ "
                          << recs[i]["updated_at"].asString() << "\n";
            }
        }
        else if (cmd == "watch")
        {
            std::string key;
            if (!(iss >> key))
            {
                std::cout << "Usage: watch <key>\n";
                continue;
            }
            bool ok = client.watch(key, [](const config_center::ConfigChangeEvent &ev) {
                std::cout << "\n[HOT-PUSH] " << ev.op << " " << ev.key << " = \"" << ev.value
                          << "\" (v" << ev.version << ")\ncfg> " << std::flush;
            });
            std::cout << (ok ? "Watching '" + key + "'\n" : "Watch failed\n");
        }
        else if (cmd == "watchall")
        {
            bool ok = client.watchAll([](const config_center::ConfigChangeEvent &ev) {
                std::cout << "\n[HOT-PUSH] " << ev.op << " " << ev.key << " = \"" << ev.value
                          << "\" (v" << ev.version << ")\ncfg> " << std::flush;
            });
            std::cout << (ok ? "Watching ALL config changes\n" : "WatchAll failed\n");
        }
        else
        {
            std::cout << "Unknown command: " << cmd << " (type 'help')\n";
        }
    }

    client.shutdown();
    return 0;
}
