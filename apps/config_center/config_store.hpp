#pragma once

#include <cstdint>
#include <ctime>
#include <deque>
#include <fstream>
#include <mutex>
#include <sstream>
#include <string>
#include <unordered_map>
#include <vector>

#include <json/json.h>

#include "rpc/common/logger.hpp"
#include "rpc/common/utils.hpp"

namespace config_center
{
    struct ConfigItem
    {
        std::string key;
        std::string value;
        int64_t version = 0;
        std::string updated_at;
    };

    struct HistoryRecord
    {
        std::string op; // "SET" or "DEL"
        std::string value;
        int64_t version = 0;
        std::string updated_at;

        HistoryRecord() = default;
        HistoryRecord(const std::string &o, const std::string &v, int64_t ver, const std::string &ts)
            : op(o), value(v), version(ver), updated_at(ts) {}
    };

    class ConfigStore
    {
    public:
        static constexpr size_t kMaxHistoryPerKey = 100;

        explicit ConfigStore(const std::string &persist_path = "")
            : _persist_path(persist_path)
        {
            if (!_persist_path.empty())
            {
                loadFromDisk();
            }
        }

        // Set key -> value with optional optimistic lock (expected_version >= 0).
        // Returns false on version conflict.
        bool set(const std::string &key, const std::string &value, int64_t expected_version,
                 ConfigItem &out_item, std::string &err_msg)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto it = _items.find(key);
            int64_t cur_ver = (it == _items.end()) ? 0 : it->second.version;
            if (expected_version >= 0 && cur_ver != expected_version)
            {
                err_msg = "Version conflict: expected " + std::to_string(expected_version) +
                          ", actual " + std::to_string(cur_ver);
                return false;
            }

            ConfigItem item;
            item.key = key;
            item.value = value;
            item.version = cur_ver + 1;
            item.updated_at = currentTimeStr();

            _items[key] = item;
            appendHistoryLocked(key, HistoryRecord("SET", item.value, item.version, item.updated_at));
            out_item = item;

            saveToDiskLocked();
            return true;
        }

        bool get(const std::string &key, ConfigItem &out_item)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto it = _items.find(key);
            if (it == _items.end())
            {
                return false;
            }
            out_item = it->second;
            return true;
        }

        bool del(const std::string &key, int64_t &out_version)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto it = _items.find(key);
            if (it == _items.end())
            {
                return false;
            }
            int64_t next_ver = it->second.version + 1;
            std::string ts = currentTimeStr();
            _items.erase(it);
            appendHistoryLocked(key, HistoryRecord("DEL", "", next_ver, ts));
            out_version = next_ver;

            saveToDiskLocked();
            return true;
        }

        std::vector<ConfigItem> list(const std::string &prefix = "")
        {
            std::unique_lock<std::mutex> lock(_mutex);
            std::vector<ConfigItem> result;
            for (const auto &kv : _items)
            {
                if (prefix.empty() || kv.first.compare(0, prefix.size(), prefix) == 0)
                {
                    result.push_back(kv.second);
                }
            }
            return result;
        }

        std::vector<HistoryRecord> history(const std::string &key)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            auto it = _history.find(key);
            if (it == _history.end())
            {
                return {};
            }
            return std::vector<HistoryRecord>(it->second.begin(), it->second.end());
        }

    private:
        void appendHistoryLocked(const std::string &key, const HistoryRecord &rec)
        {
            auto &q = _history[key];
            q.push_back(rec);
            while (q.size() > kMaxHistoryPerKey)
            {
                q.pop_front();
            }
        }

        static std::string currentTimeStr()
        {
            time_t t = time(nullptr);
            struct tm lt;
            localtime_r(&t, &lt);
            char buf[32] = {0};
            strftime(buf, sizeof(buf) - 1, "%Y-%m-%d %H:%M:%S", &lt);
            return std::string(buf);
        }

        void saveToDiskLocked()
        {
            if (_persist_path.empty())
            {
                return;
            }
            Json::Value root(Json::objectValue);
            Json::Value items_json(Json::objectValue);
            for (const auto &kv : _items)
            {
                Json::Value v(Json::objectValue);
                v["value"] = kv.second.value;
                v["version"] = static_cast<Json::Int64>(kv.second.version);
                v["updated_at"] = kv.second.updated_at;
                items_json[kv.first] = v;
            }
            root["items"] = items_json;

            Json::Value hist_json(Json::objectValue);
            for (const auto &kv : _history)
            {
                Json::Value arr(Json::arrayValue);
                for (const auto &rec : kv.second)
                {
                    Json::Value r(Json::objectValue);
                    r["op"] = rec.op;
                    r["value"] = rec.value;
                    r["version"] = static_cast<Json::Int64>(rec.version);
                    r["updated_at"] = rec.updated_at;
                    arr.append(r);
                }
                hist_json[kv.first] = arr;
            }
            root["history"] = hist_json;

            std::string content;
            if (!rpc::JsonUtil::serialize(root, content))
            {
                ELOG("Failed to serialize ConfigStore to JSON!");
                return;
            }

            // Write to temp file then rename for atomic persistence
            std::string tmp_path = _persist_path + ".tmp";
            std::ofstream ofs(tmp_path, std::ios::binary | std::ios::trunc);
            if (!ofs.is_open())
            {
                ELOG("Failed to open persistence file: %s", tmp_path.c_str());
                return;
            }
            ofs << content;
            ofs.close();
            std::rename(tmp_path.c_str(), _persist_path.c_str());
        }

        void loadFromDisk()
        {
            std::ifstream ifs(_persist_path, std::ios::binary);
            if (!ifs.is_open())
            {
                return;
            }
            std::stringstream ss;
            ss << ifs.rdbuf();
            Json::Value root;
            if (!rpc::JsonUtil::unserialize(ss.str(), root) || !root.isObject())
            {
                ELOG("Failed to parse persistence file: %s", _persist_path.c_str());
                return;
            }
            if (root["items"].isObject())
            {
                for (const auto &key : root["items"].getMemberNames())
                {
                    const auto &v = root["items"][key];
                    if (!v.isObject() || !v["value"].isString() || !v["version"].isIntegral())
                    {
                        continue;
                    }
                    ConfigItem item;
                    item.key = key;
                    item.value = v["value"].asString();
                    item.version = static_cast<int64_t>(v["version"].asInt64());
                    item.updated_at = v["updated_at"].isString() ? v["updated_at"].asString() : "";
                    _items[key] = item;
                }
            }
            if (root["history"].isObject())
            {
                for (const auto &key : root["history"].getMemberNames())
                {
                    const auto &arr = root["history"][key];
                    if (!arr.isArray()) continue;
                    for (Json::ArrayIndex i = 0; i < arr.size(); ++i)
                    {
                        if (!arr[i].isObject() || !arr[i]["op"].isString() || !arr[i]["version"].isIntegral())
                        {
                            continue;
                        }
                        HistoryRecord rec;
                        rec.op = arr[i]["op"].asString();
                        rec.value = arr[i]["value"].isString() ? arr[i]["value"].asString() : "";
                        rec.version = static_cast<int64_t>(arr[i]["version"].asInt64());
                        rec.updated_at = arr[i]["updated_at"].isString() ? arr[i]["updated_at"].asString() : "";
                        appendHistoryLocked(key, rec);
                    }
                }
            }
            ILOG("Loaded %zu config items from %s", _items.size(), _persist_path.c_str());
        }

    private:
        std::string _persist_path;
        std::mutex _mutex;
        std::unordered_map<std::string, ConfigItem> _items;
        std::unordered_map<std::string, std::deque<HistoryRecord>> _history;
    };
} // namespace config_center
