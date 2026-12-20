#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "rpc/client/clients.hpp"
#include "rpc/common/utils.hpp"

namespace config_center
{
    struct ConfigChangeEvent
    {
        std::string op; // "SET" or "DEL"
        std::string key;
        std::string value;
        int64_t version = 0;
        std::string updated_at;
    };

    struct CachedConfig
    {
        std::string value;
        int64_t version = 0;
        std::string updated_at;

        CachedConfig() = default;
        CachedConfig(const std::string &v, int64_t ver, const std::string &ts)
            : value(v), version(ver), updated_at(ts) {}
    };

    class ConfigClient
    {
    public:
        using WatchCallback = std::function<void(const ConfigChangeEvent &)>;

        ConfigClient(const std::string &registry_ip, int registry_port,
                     const std::string &broker_ip, int broker_port,
                     rpc::client::LoadBalanceStrategy lb = rpc::client::LoadBalanceStrategy::ROUND_ROBIN)
            : _rpc_client(true, registry_ip, registry_port, lb),
              _topic_client(broker_ip, broker_port)
        {
            _rpc_client.setTimeout(2000);
            _rpc_client.setMaxRetries(2);
        }

        void setTimeout(int timeout_ms) { _rpc_client.setTimeout(timeout_ms); }
        void setMaxRetries(int retries) { _rpc_client.setMaxRetries(retries); }

        bool set(const std::string &key, const std::string &value, int64_t expected_version = -1,
                 int64_t *out_version = nullptr, std::string *out_err = nullptr)
        {
            Json::Value rsp;
            if (!_rpc_client.callTyped("ConfigSet", rsp, key, value, expected_version))
            {
                if (out_err) *out_err = "RPC call ConfigSet failed";
                return false;
            }
            if (!rsp["ok"].asBool())
            {
                if (out_err) *out_err = rsp["error"].asString();
                return false;
            }
            int64_t ver = static_cast<int64_t>(rsp["version"].asInt64());
            std::string ts = rsp["updated_at"].asString();
            updateCache(key, value, ver, ts);
            if (out_version) *out_version = ver;
            return true;
        }

        // Fetches from remote config server; falls back to local cache if remote is unavailable.
        bool get(const std::string &key, std::string &out_value, int64_t *out_version = nullptr,
                 bool *from_cache = nullptr)
        {
            Json::Value rsp;
            if (_rpc_client.callTyped("ConfigGet", rsp, key))
            {
                if (from_cache) *from_cache = false;
                if (!rsp["found"].asBool())
                {
                    eraseCache(key);
                    return false;
                }
                out_value = rsp["value"].asString();
                int64_t ver = static_cast<int64_t>(rsp["version"].asInt64());
                std::string ts = rsp["updated_at"].asString();
                updateCache(key, out_value, ver, ts);
                if (out_version) *out_version = ver;
                return true;
            }

            // Fallback to local cache when remote server is unreachable
            std::unique_lock<std::mutex> lock(_cache_mutex);
            auto it = _cache.find(key);
            if (it != _cache.end())
            {
                out_value = it->second.value;
                if (out_version) *out_version = it->second.version;
                if (from_cache) *from_cache = true;
                return true;
            }
            return false;
        }

        bool del(const std::string &key)
        {
            Json::Value rsp;
            if (!_rpc_client.callTyped("ConfigDel", rsp, key))
            {
                return false;
            }
            if (!rsp["ok"].asBool())
            {
                return false;
            }
            eraseCache(key);
            return true;
        }

        bool list(const std::string &prefix, Json::Value &out_items)
        {
            Json::Value rsp;
            if (!_rpc_client.callTyped("ConfigList", rsp, prefix))
            {
                return false;
            }
            out_items = rsp["items"];
            return true;
        }

        bool history(const std::string &key, Json::Value &out_records)
        {
            Json::Value rsp;
            if (!_rpc_client.callTyped("ConfigHistory", rsp, key))
            {
                return false;
            }
            out_records = rsp["records"];
            return true;
        }

        bool watch(const std::string &key, const WatchCallback &cb)
        {
            return watchTopic("cfg:" + key, cb);
        }

        bool watchAll(const WatchCallback &cb)
        {
            return watchTopic("cfg:*", cb);
        }

        bool getCached(const std::string &key, CachedConfig &out)
        {
            std::unique_lock<std::mutex> lock(_cache_mutex);
            auto it = _cache.find(key);
            if (it == _cache.end())
            {
                return false;
            }
            out = it->second;
            return true;
        }

        void shutdown()
        {
            _topic_client.shutdown();
        }

    private:
        bool watchTopic(const std::string &topic, const WatchCallback &cb)
        {
            _topic_client.create(topic);
            return _topic_client.subscribe(topic, [this, cb](const std::string &, const std::string &payload) {
                Json::Value j;
                if (!rpc::JsonUtil::unserialize(payload, j) || !j.isObject())
                {
                    return;
                }
                ConfigChangeEvent ev;
                ev.op = j["op"].isString() ? j["op"].asString() : "";
                ev.key = j["key"].isString() ? j["key"].asString() : "";
                ev.value = j["value"].isString() ? j["value"].asString() : "";
                ev.version = j["version"].isIntegral() ? static_cast<int64_t>(j["version"].asInt64()) : 0;
                ev.updated_at = j["updated_at"].isString() ? j["updated_at"].asString() : "";

                if (ev.op == "SET")
                {
                    updateCache(ev.key, ev.value, ev.version, ev.updated_at);
                }
                else if (ev.op == "DEL")
                {
                    eraseCache(ev.key, ev.version);
                }
                if (cb)
                {
                    cb(ev);
                }
            });
        }

        void updateCache(const std::string &key, const std::string &value, int64_t version, const std::string &ts)
        {
            std::unique_lock<std::mutex> lock(_cache_mutex);
            auto it = _cache.find(key);
            if (it != _cache.end() && version < it->second.version)
            {
                // Ignore stale out-of-order read response to avoid regressing newer cached version.
                return;
            }
            _cache[key] = {value, version, ts};
        }

        void eraseCache(const std::string &key, int64_t version = -1)
        {
            std::unique_lock<std::mutex> lock(_cache_mutex);
            auto it = _cache.find(key);
            if (it != _cache.end() && version >= 0 && version < it->second.version)
            {
                return;
            }
            _cache.erase(key);
        }

    private:
        rpc::client::RpcClient _rpc_client;
        rpc::client::TopicClient _topic_client;
        std::mutex _cache_mutex;
        std::unordered_map<std::string, CachedConfig> _cache;
    };
} // namespace config_center
