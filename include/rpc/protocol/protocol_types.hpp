#pragma once

#include <string>
#include <unordered_map>
#include <utility>

namespace rpc
{
#define KEY_METHOD "method"
#define KEY_PARAMS "parameters"
#define KEY_TOPIC_KEY "topic_key"
#define KEY_TOPIC_MSG "topic_msg"
#define KEY_OPTYPE "optype"
#define KEY_HOST "host"
#define KEY_HOST_IP "ip"
#define KEY_HOST_PORT "port"
#define KEY_RCODE "rcode"
#define KEY_RESULT "result"
#define KEY_TIMESTAMP "ts"

    using Address = std::pair<std::string, int>;

    enum class MType
    {
        REQ_RPC = 0,
        RSP_RPC,
        REQ_TOPIC,
        RSP_TOPIC,
        REQ_SERVICE,
        RSP_SERVICE,
        REQ_HEARTBEAT,
        RSP_HEARTBEAT
    };

    enum class RCode
    {
        RCODE_OK = 0,
        RCODE_PARSE_FAILED,
        RCODE_ERROR_MSGTYPE,
        RCODE_INVALID_MSG,
        RCODE_DISCONNECTED,
        RCODE_INVALID_PARAMS,
        RCODE_NOT_FOUND_SERVICE,
        RCODE_INVALID_OPTYPE,
        RCODE_NOT_FOUND_TOPIC,
        RCODE_INTERNAL_ERROR,
        RCODE_TIMEOUT,
        RCODE_CIRCUIT_OPEN
    };

    inline std::string errReason(RCode code)
    {
        static const std::unordered_map<RCode, std::string> err_map = {
            {RCode::RCODE_OK, "OK"},
            {RCode::RCODE_PARSE_FAILED, "Message parse failed"},
            {RCode::RCODE_ERROR_MSGTYPE, "Invalid message type"},
            {RCode::RCODE_INVALID_MSG, "Invalid message"},
            {RCode::RCODE_DISCONNECTED, "Connection disconnected"},
            {RCode::RCODE_INVALID_PARAMS, "Invalid RPC parameters"},
            {RCode::RCODE_NOT_FOUND_SERVICE, "Service method not found"},
            {RCode::RCODE_INVALID_OPTYPE, "Invalid operation type"},
            {RCode::RCODE_NOT_FOUND_TOPIC, "Topic not found"},
            {RCode::RCODE_INTERNAL_ERROR, "Server internal error"},
            {RCode::RCODE_TIMEOUT, "Request timeout"},
            {RCode::RCODE_CIRCUIT_OPEN, "Circuit breaker open"}};
        auto it = err_map.find(code);
        if (it == err_map.end())
        {
            return "Unknown error";
        }
        return it->second;
    }

    enum class RType
    {
        REQ_ASYNC = 0,
        REQ_CALLBACK
    };

    enum class TopicOptype
    {
        TOPIC_CREATE = 0,
        TOPIC_REMOVE,
        TOPIC_SUBSCRIBE,
        TOPIC_CANCEL,
        TOPIC_PUBLISH
    };

    enum class ServiceOptype
    {
        SERVICE_REGISTRY = 0,
        SERVICE_DISCOVER,
        SERVICE_ONLINE,
        SERVICE_OFFLINE,
        SERVICE_UNKNOWN
    };
} // namespace rpc
