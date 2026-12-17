#pragma once

#include <atomic>
#include <iomanip>
#include <memory>
#include <random>
#include <sstream>
#include <string>

#include <json/json.h>

#include "rpc/common/logger.hpp"

namespace rpc
{
    class JsonUtil
    {
    public:
        static bool serialize(const Json::Value &val, std::string &body)
        {
            std::stringstream ss;
            Json::StreamWriterBuilder swb;
            swb["indentation"] = "";
            std::unique_ptr<Json::StreamWriter> sw(swb.newStreamWriter());
            int ret = sw->write(val, &ss);
            if (ret != 0)
            {
                ELOG("JSON serialize failed!");
                return false;
            }
            body = ss.str();
            return true;
        }

        static bool unserialize(const std::string &body, Json::Value &val)
        {
            Json::CharReaderBuilder crb;
            std::unique_ptr<Json::CharReader> cr(crb.newCharReader());
            std::string errs;
            bool ret = cr->parse(body.c_str(), body.c_str() + body.size(), &val, &errs);
            if (!ret)
            {
                ELOG("JSON unserialize failed: %s", errs.c_str());
                return false;
            }
            return true;
        }
    };

    class UuidGenerator
    {
    public:
        static std::string next()
        {
            thread_local std::mt19937 generator(std::random_device{}());
            thread_local std::uniform_int_distribution<int> distribution(0, 255);

            std::stringstream ss;
            for (int i = 0; i < 8; ++i)
            {
                if (i == 4 || i == 6)
                {
                    ss << "-";
                }
                ss << std::setw(2) << std::setfill('0') << std::hex << distribution(generator);
            }
            ss << "-";

            static std::atomic<size_t> seq(1);
            size_t cur = seq.fetch_add(1, std::memory_order_relaxed);
            for (int i = 7; i >= 0; --i)
            {
                if (i == 5)
                {
                    ss << "-";
                }
                ss << std::setw(2) << std::setfill('0') << std::hex << ((cur >> (i * 8)) & 0xFF);
            }
            return ss.str();
        }
    };
} // namespace rpc
