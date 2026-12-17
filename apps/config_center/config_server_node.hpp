#pragma once

#include <cstdint>
#include <memory>
#include <string>

#include "config_store.hpp"
#include "rpc/client/clients.hpp"
#include "rpc/common/utils.hpp"
#include "rpc/server/servers.hpp"

namespace config_center
{
    class ConfigServerNode
    {
    public:
        ConfigServerNode(const std::string &ip, int port,
                         const std::string &registry_ip, int registry_port,
                         const std::string &broker_ip, int broker_port,
                         const std::string &persist_path = "config_data.json",
                         int io_threads = 2, int worker_threads = 4)
            : _store(std::make_shared<ConfigStore>(persist_path)),
              _topic_client(std::make_shared<rpc::client::TopicClient>(broker_ip, broker_port)),
              _rpc_server(rpc::Address(ip, port), true, rpc::Address(registry_ip, registry_port),
                          io_threads, worker_threads)
        {
            _topic_client->create("cfg:*");
            registerMethods();
        }

        void start()
        {
            _rpc_server.start();
        }

    private:
        void publishChange(const std::string &op, const std::string &key,
                           const std::string &value, int64_t version, const std::string &updated_at)
        {
            Json::Value ev(Json::objectValue);
            ev["op"] = op;
            ev["key"] = key;
            ev["value"] = value;
            ev["version"] = static_cast<Json::Int64>(version);
            ev["updated_at"] = updated_at;

            std::string payload;
            if (!rpc::JsonUtil::serialize(ev, payload))
            {
                return;
            }
            const std::string key_topic = "cfg:" + key;
            _topic_client->create(key_topic);
            _topic_client->publish(key_topic, payload);
            _topic_client->publish("cfg:*", payload);
        }

        void registerMethods()
        {
            auto store = _store;

            _rpc_server.registerTypedMethod(
                "ConfigSet",
                [this, store](const std::string &key, const std::string &value, int64_t expected_version) {
                    ConfigItem item;
                    std::string err;
                    Json::Value rsp(Json::objectValue);
                    if (!store->set(key, value, expected_version, item, err))
                    {
                        rsp["ok"] = false;
                        rsp["error"] = err;
                        return rsp;
                    }
                    rsp["ok"] = true;
                    rsp["version"] = static_cast<Json::Int64>(item.version);
                    rsp["updated_at"] = item.updated_at;
                    publishChange("SET", item.key, item.value, item.version, item.updated_at);
                    return rsp;
                });

            _rpc_server.registerTypedMethod(
                "ConfigGet",
                [store](const std::string &key) {
                    ConfigItem item;
                    Json::Value rsp(Json::objectValue);
                    if (!store->get(key, item))
                    {
                        rsp["found"] = false;
                        return rsp;
                    }
                    rsp["found"] = true;
                    rsp["key"] = item.key;
                    rsp["value"] = item.value;
                    rsp["version"] = static_cast<Json::Int64>(item.version);
                    rsp["updated_at"] = item.updated_at;
                    return rsp;
                });

            _rpc_server.registerTypedMethod(
                "ConfigDel",
                [this, store](const std::string &key) {
                    int64_t ver = 0;
                    Json::Value rsp(Json::objectValue);
                    if (!store->del(key, ver))
                    {
                        rsp["ok"] = false;
                        return rsp;
                    }
                    rsp["ok"] = true;
                    rsp["version"] = static_cast<Json::Int64>(ver);
                    publishChange("DEL", key, "", ver, "");
                    return rsp;
                });

            _rpc_server.registerTypedMethod(
                "ConfigList",
                [store](const std::string &prefix) {
                    auto items = store->list(prefix);
                    Json::Value rsp(Json::objectValue);
                    Json::Value arr(Json::arrayValue);
                    for (const auto &item : items)
                    {
                        Json::Value v(Json::objectValue);
                        v["key"] = item.key;
                        v["value"] = item.value;
                        v["version"] = static_cast<Json::Int64>(item.version);
                        v["updated_at"] = item.updated_at;
                        arr.append(v);
                    }
                    rsp["items"] = arr;
                    return rsp;
                });

            _rpc_server.registerTypedMethod(
                "ConfigHistory",
                [store](const std::string &key) {
                    auto records = store->history(key);
                    Json::Value rsp(Json::objectValue);
                    Json::Value arr(Json::arrayValue);
                    for (const auto &rec : records)
                    {
                        Json::Value v(Json::objectValue);
                        v["op"] = rec.op;
                        v["value"] = rec.value;
                        v["version"] = static_cast<Json::Int64>(rec.version);
                        v["updated_at"] = rec.updated_at;
                        arr.append(v);
                    }
                    rsp["records"] = arr;
                    return rsp;
                });
        }

    private:
        std::shared_ptr<ConfigStore> _store;
        rpc::client::TopicClient::ptr _topic_client;
        rpc::server::RpcServer _rpc_server;
    };
} // namespace config_center
