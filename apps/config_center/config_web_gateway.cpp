#include <chrono>
#include <cstdlib>
#include <deque>
#include <fstream>
#include <iostream>
#include <mutex>
#include <sstream>
#include <string>
#include <vector>

#include "config_sdk.hpp"
#include "mini_http.hpp"

namespace
{
    using Clock = std::chrono::steady_clock;

    // Live downstream business service controlled dynamically by ConfigCenter hot-push!
    class DemoBusinessService
    {
    public:
        explicit DemoBusinessService(config_center::ConfigClient &client) : _client(client)
        {
            bootstrapDefaults();
            subscribeHotReload();
        }

        Json::Value statusJson()
        {
            std::unique_lock<std::mutex> lock(_mutex);
            pruneWindowLocked();

            Json::Value root(Json::objectValue);
            root["maintenance_mode"] = _maintenance_mode;
            root["rate_limit"] = _rate_limit;
            root["welcome_msg"] = _welcome_msg;
            root["window_seconds"] = 5;
            root["current_window_count"] = static_cast<int>(_req_timestamps.size());
            root["total_passed"] = _total_passed;
            root["total_limited"] = _total_limited;
            root["total_maintenance_blocked"] = _total_maint_blocked;

            Json::Value events(Json::arrayValue);
            for (const auto &ev : _push_feed)
            {
                Json::Value j(Json::objectValue);
                j["op"] = ev.op;
                j["key"] = ev.key;
                j["value"] = ev.value;
                j["version"] = static_cast<Json::Int64>(ev.version);
                j["updated_at"] = ev.updated_at;
                events.append(j);
            }
            root["push_events"] = events;
            return root;
        }

        void invoke(mini_http::Response &rsp)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            pruneWindowLocked();

            Json::Value body(Json::objectValue);
            if (_maintenance_mode)
            {
                ++_total_maint_blocked;
                body["ok"] = false;
                body["code"] = 503;
                body["message"] = "Service is in MAINTENANCE mode (hot-switched via ConfigCenter)";
                std::string s;
                rpc::JsonUtil::serialize(body, s);
                rsp.setJson(s, 503, "Service Unavailable");
                return;
            }

            if (static_cast<int>(_req_timestamps.size()) >= _rate_limit)
            {
                ++_total_limited;
                body["ok"] = false;
                body["code"] = 429;
                body["message"] = "Rate limited! Current limit = " + std::to_string(_rate_limit) + " reqs / 5s";
                body["rate_limit"] = _rate_limit;
                body["current_window_count"] = static_cast<int>(_req_timestamps.size());
                std::string s;
                rpc::JsonUtil::serialize(body, s);
                rsp.setJson(s, 429, "Too Many Requests");
                return;
            }

            _req_timestamps.push_back(Clock::now());
            ++_total_passed;
            body["ok"] = true;
            body["code"] = 200;
            body["message"] = _welcome_msg;
            body["rate_limit"] = _rate_limit;
            body["remaining_in_window"] = _rate_limit - static_cast<int>(_req_timestamps.size());
            std::string s;
            rpc::JsonUtil::serialize(body, s);
            rsp.setJson(s, 200, "OK");
        }

    private:
        void bootstrapDefaults()
        {
            std::string v;
            if (!_client.get("biz.maintenance_mode", v))
            {
                _client.set("biz.maintenance_mode", "false");
            }
            else
            {
                applyConfig("biz.maintenance_mode", v);
            }

            if (!_client.get("biz.rate_limit", v))
            {
                _client.set("biz.rate_limit", "5");
            }
            else
            {
                applyConfig("biz.rate_limit", v);
            }

            if (!_client.get("biz.welcome_msg", v))
            {
                _client.set("biz.welcome_msg", "Hello from RPC ConfigCenter!");
            }
            else
            {
                applyConfig("biz.welcome_msg", v);
            }
        }

        void subscribeHotReload()
        {
            _client.watchAll([this](const config_center::ConfigChangeEvent &ev) {
                std::unique_lock<std::mutex> lock(_mutex);
                _push_feed.push_front(ev);
                if (_push_feed.size() > 30)
                {
                    _push_feed.pop_back();
                }
                if (ev.op == "SET")
                {
                    applyConfigLocked(ev.key, ev.value);
                }
            });
        }

        void applyConfig(const std::string &key, const std::string &value)
        {
            std::unique_lock<std::mutex> lock(_mutex);
            applyConfigLocked(key, value);
        }

        void applyConfigLocked(const std::string &key, const std::string &value)
        {
            if (key == "biz.maintenance_mode")
            {
                _maintenance_mode = (value == "true" || value == "1" || value == "on");
            }
            else if (key == "biz.rate_limit")
            {
                int parsed = std::atoi(value.c_str());
                if (parsed >= 1)
                {
                    _rate_limit = parsed;
                }
            }
            else if (key == "biz.welcome_msg")
            {
                _welcome_msg = value;
            }
        }

        void pruneWindowLocked()
        {
            auto cutoff = Clock::now() - std::chrono::seconds(5);
            while (!_req_timestamps.empty() && _req_timestamps.front() < cutoff)
            {
                _req_timestamps.pop_front();
            }
        }

    private:
        config_center::ConfigClient &_client;
        std::mutex _mutex;
        bool _maintenance_mode = false;
        int _rate_limit = 5;
        std::string _welcome_msg = "Hello from RPC ConfigCenter!";
        std::deque<Clock::time_point> _req_timestamps;
        std::deque<config_center::ConfigChangeEvent> _push_feed;
        int _total_passed = 0;
        int _total_limited = 0;
        int _total_maint_blocked = 0;
    };

    std::string loadIndexHtml(const std::string &custom_path)
    {
        std::vector<std::string> candidates;
        if (!custom_path.empty()) candidates.push_back(custom_path);
        candidates.push_back("apps/config_center/wwwroot/index.html");
        candidates.push_back("../apps/config_center/wwwroot/index.html");
        candidates.push_back("wwwroot/index.html");

        for (const auto &path : candidates)
        {
            std::ifstream ifs(path, std::ios::binary);
            if (ifs.is_open())
            {
                std::stringstream ss;
                ss << ifs.rdbuf();
                ILOG("Loaded Web UI from: %s", path.c_str());
                return ss.str();
            }
        }
        return "<h1>index.html not found</h1><p>Run config_web_gateway from the rpc/ directory.</p>";
    }
} // namespace

int main(int argc, char *argv[])
{
    int http_port = (argc > 1) ? std::atoi(argv[1]) : 8085;
    std::string reg_ip = (argc > 2) ? argv[2] : "127.0.0.1";
    int reg_port = (argc > 3) ? std::atoi(argv[3]) : 8080;
    std::string broker_ip = (argc > 4) ? argv[4] : "127.0.0.1";
    int broker_port = (argc > 5) ? std::atoi(argv[5]) : 7070;
    std::string html_path = (argc > 6) ? argv[6] : "";

    config_center::ConfigClient config_client(reg_ip, reg_port, broker_ip, broker_port);
    DemoBusinessService biz_service(config_client);

    mini_http::HttpServer http(http_port, 4);

    http.route("GET", "/", [html_path](const mini_http::Request &, mini_http::Response &rsp) {
        rsp.setHtml(loadIndexHtml(html_path));
    });

    http.route("GET", "/api/configs", [&config_client](const mini_http::Request &req, mini_http::Response &rsp) {
        std::string prefix;
        auto it = req.query.find("prefix");
        if (it != req.query.end()) prefix = it->second;

        Json::Value items;
        Json::Value out(Json::objectValue);
        if (!config_client.list(prefix, items))
        {
            out["ok"] = false;
            out["error"] = "Failed to fetch configs from ConfigCenter";
            std::string s;
            rpc::JsonUtil::serialize(out, s);
            rsp.setJson(s, 502, "Bad Gateway");
            return;
        }
        out["ok"] = true;
        out["items"] = items;
        std::string s;
        rpc::JsonUtil::serialize(out, s);
        rsp.setJson(s);
    });

    http.route("POST", "/api/configs", [&config_client](const mini_http::Request &req, mini_http::Response &rsp) {
        Json::Value body;
        Json::Value out(Json::objectValue);
        if (!rpc::JsonUtil::unserialize(req.body, body) || !body.isObject() ||
            !body["key"].isString() || !body["value"].isString())
        {
            out["ok"] = false;
            out["error"] = "Invalid JSON body: require string 'key' and 'value'";
            std::string s;
            rpc::JsonUtil::serialize(out, s);
            rsp.setJson(s, 400, "Bad Request");
            return;
        }
        int64_t expected_ver = body.isMember("expected_version") && body["expected_version"].isIntegral()
                                   ? static_cast<int64_t>(body["expected_version"].asInt64())
                                   : -1;
        int64_t new_ver = 0;
        std::string err;
        if (!config_client.set(body["key"].asString(), body["value"].asString(), expected_ver, &new_ver, &err))
        {
            out["ok"] = false;
            out["error"] = err;
            std::string s;
            rpc::JsonUtil::serialize(out, s);
            int code = (err.find("Version conflict") != std::string::npos) ? 409 : 500;
            rsp.setJson(s, code, code == 409 ? "Conflict" : "Internal Server Error");
            return;
        }
        out["ok"] = true;
        out["version"] = static_cast<Json::Int64>(new_ver);
        std::string s;
        rpc::JsonUtil::serialize(out, s);
        rsp.setJson(s);
    });

    http.route("DELETE", "/api/configs", [&config_client](const mini_http::Request &req, mini_http::Response &rsp) {
        Json::Value out(Json::objectValue);
        auto it = req.query.find("key");
        if (it == req.query.end() || it->second.empty())
        {
            out["ok"] = false;
            out["error"] = "Missing query param 'key'";
            std::string s;
            rpc::JsonUtil::serialize(out, s);
            rsp.setJson(s, 400, "Bad Request");
            return;
        }
        bool ok = config_client.del(it->second);
        out["ok"] = ok;
        if (!ok) out["error"] = "Key not found or delete failed";
        std::string s;
        rpc::JsonUtil::serialize(out, s);
        rsp.setJson(s, ok ? 200 : 404, ok ? "OK" : "Not Found");
    });

    http.route("GET", "/api/history", [&config_client](const mini_http::Request &req, mini_http::Response &rsp) {
        Json::Value out(Json::objectValue);
        auto it = req.query.find("key");
        if (it == req.query.end() || it->second.empty())
        {
            out["ok"] = false;
            out["error"] = "Missing query param 'key'";
            std::string s;
            rpc::JsonUtil::serialize(out, s);
            rsp.setJson(s, 400, "Bad Request");
            return;
        }
        Json::Value recs;
        if (!config_client.history(it->second, recs))
        {
            out["ok"] = false;
            out["error"] = "Failed to fetch history";
            std::string s;
            rpc::JsonUtil::serialize(out, s);
            rsp.setJson(s, 502, "Bad Gateway");
            return;
        }
        out["ok"] = true;
        out["records"] = recs;
        std::string s;
        rpc::JsonUtil::serialize(out, s);
        rsp.setJson(s);
    });

    http.route("GET", "/api/biz/status", [&biz_service](const mini_http::Request &, mini_http::Response &rsp) {
        std::string s;
        rpc::JsonUtil::serialize(biz_service.statusJson(), s);
        rsp.setJson(s);
    });

    http.route("POST", "/api/biz/invoke", [&biz_service](const mini_http::Request &, mini_http::Response &rsp) {
        biz_service.invoke(rsp);
    });

    http.start();
    return 0;
}
