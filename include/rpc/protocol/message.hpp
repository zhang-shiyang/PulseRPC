#pragma once

#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "rpc/common/logger.hpp"
#include "rpc/common/utils.hpp"
#include "rpc/protocol/protocol_types.hpp"

namespace rpc
{
    class BaseMessage
    {
    public:
        using ptr = std::shared_ptr<BaseMessage>;

        virtual ~BaseMessage() = default;

        virtual void setId(const std::string &id)
        {
            _rid = id;
        }

        virtual std::string rid() const
        {
            return _rid;
        }

        virtual void setMType(MType mtype)
        {
            _mtype = mtype;
        }

        virtual MType mtype() const
        {
            return _mtype;
        }

        virtual std::string serialize() = 0;
        virtual bool unserialize(const std::string &msg) = 0;
        virtual bool check() = 0;

    private:
        MType _mtype = MType::REQ_RPC;
        std::string _rid;
    };

    class JsonMessage : public BaseMessage
    {
    public:
        using ptr = std::shared_ptr<JsonMessage>;

        std::string serialize() override
        {
            std::string body;
            if (!JsonUtil::serialize(_body, body))
            {
                return std::string();
            }
            return body;
        }

        bool unserialize(const std::string &msg) override
        {
            if (!JsonUtil::unserialize(msg, _body))
            {
                return false;
            }
            if (!_body.isObject())
            {
                ELOG("Invalid JSON payload: root value must be a JSON object!");
                _body = Json::Value(Json::objectValue);
                return false;
            }
            return true;
        }

    protected:
        Json::Value _body;
    };

    class JsonRequest : public JsonMessage
    {
    public:
        using ptr = std::shared_ptr<JsonRequest>;
    };

    class JsonResponse : public JsonMessage
    {
    public:
        using ptr = std::shared_ptr<JsonResponse>;

        bool check() override
        {
            if (_body[KEY_RCODE].isNull() || !_body[KEY_RCODE].isIntegral())
            {
                ELOG("Missing or invalid rcode in response!");
                return false;
            }
            return true;
        }

        virtual RCode rcode() const
        {
            return static_cast<RCode>(_body[KEY_RCODE].asInt());
        }

        virtual void setRCode(RCode rcode)
        {
            _body[KEY_RCODE] = static_cast<int>(rcode);
        }
    };

    class RpcRequest : public JsonRequest
    {
    public:
        using ptr = std::shared_ptr<RpcRequest>;

        bool check() override
        {
            if (_body[KEY_METHOD].isNull() || !_body[KEY_METHOD].isString())
            {
                ELOG("Missing or invalid method in RpcRequest!");
                return false;
            }
            if (_body[KEY_PARAMS].isNull() || !_body[KEY_PARAMS].isObject())
            {
                ELOG("Missing or invalid parameters in RpcRequest!");
                return false;
            }
            return true;
        }

        std::string method() const
        {
            return _body[KEY_METHOD].asString();
        }

        void setMethod(const std::string &method_name)
        {
            _body[KEY_METHOD] = method_name;
        }

        Json::Value params() const
        {
            return _body[KEY_PARAMS];
        }

        void setParams(const Json::Value &params)
        {
            _body[KEY_PARAMS] = params;
        }
    };

    class TopicRequest : public JsonRequest
    {
    public:
        using ptr = std::shared_ptr<TopicRequest>;

        bool check() override
        {
            if (_body[KEY_TOPIC_KEY].isNull() || !_body[KEY_TOPIC_KEY].isString())
            {
                ELOG("Missing or invalid topic_key in TopicRequest!");
                return false;
            }
            if (_body[KEY_OPTYPE].isNull() || !_body[KEY_OPTYPE].isIntegral())
            {
                ELOG("Missing or invalid optype in TopicRequest!");
                return false;
            }
            if (_body[KEY_OPTYPE].asInt() == static_cast<int>(TopicOptype::TOPIC_PUBLISH) &&
                (_body[KEY_TOPIC_MSG].isNull() || !_body[KEY_TOPIC_MSG].isString()))
            {
                ELOG("Missing or invalid topic_msg in TOPIC_PUBLISH request!");
                return false;
            }
            return true;
        }

        std::string topicKey() const
        {
            return _body[KEY_TOPIC_KEY].asString();
        }

        void setTopicKey(const std::string &key)
        {
            _body[KEY_TOPIC_KEY] = key;
        }

        TopicOptype optype() const
        {
            return static_cast<TopicOptype>(_body[KEY_OPTYPE].asInt());
        }

        void setOptype(TopicOptype optype)
        {
            _body[KEY_OPTYPE] = static_cast<int>(optype);
        }

        std::string topicMsg() const
        {
            return _body[KEY_TOPIC_MSG].asString();
        }

        void setTopicMsg(const std::string &msg)
        {
            _body[KEY_TOPIC_MSG] = msg;
        }
    };

    class ServiceRequest : public JsonRequest
    {
    public:
        using ptr = std::shared_ptr<ServiceRequest>;

        bool check() override
        {
            if (_body[KEY_METHOD].isNull() || !_body[KEY_METHOD].isString())
            {
                ELOG("Missing or invalid method in ServiceRequest!");
                return false;
            }
            if (_body[KEY_OPTYPE].isNull() || !_body[KEY_OPTYPE].isIntegral())
            {
                ELOG("Missing or invalid optype in ServiceRequest!");
                return false;
            }
            if (_body[KEY_OPTYPE].asInt() != static_cast<int>(ServiceOptype::SERVICE_DISCOVER) &&
                (_body[KEY_HOST].isNull() || !_body[KEY_HOST].isObject() ||
                 _body[KEY_HOST][KEY_HOST_IP].isNull() || !_body[KEY_HOST][KEY_HOST_IP].isString() ||
                 _body[KEY_HOST][KEY_HOST_PORT].isNull() || !_body[KEY_HOST][KEY_HOST_PORT].isIntegral()))
            {
                ELOG("Missing or invalid host in ServiceRequest!");
                return false;
            }
            return true;
        }

        std::string method() const
        {
            return _body[KEY_METHOD].asString();
        }

        void setMethod(const std::string &name)
        {
            _body[KEY_METHOD] = name;
        }

        ServiceOptype optype() const
        {
            return static_cast<ServiceOptype>(_body[KEY_OPTYPE].asInt());
        }

        void setOptype(ServiceOptype optype)
        {
            _body[KEY_OPTYPE] = static_cast<int>(optype);
        }

        Address host() const
        {
            return {_body[KEY_HOST][KEY_HOST_IP].asString(), _body[KEY_HOST][KEY_HOST_PORT].asInt()};
        }

        void setHost(const Address &host)
        {
            Json::Value val;
            val[KEY_HOST_IP] = host.first;
            val[KEY_HOST_PORT] = host.second;
            _body[KEY_HOST] = val;
        }
    };

    class RpcResponse : public JsonResponse
    {
    public:
        using ptr = std::shared_ptr<RpcResponse>;

        bool check() override
        {
            if (!JsonResponse::check())
            {
                return false;
            }
            // Error responses may carry a null result; only RCODE_OK requires a non-null result.
            if (rcode() == RCode::RCODE_OK && _body[KEY_RESULT].isNull())
            {
                ELOG("Missing result in successful RpcResponse!");
                return false;
            }
            return true;
        }

        Json::Value result() const
        {
            return _body[KEY_RESULT];
        }

        void setResult(const Json::Value &result)
        {
            _body[KEY_RESULT] = result;
        }
    };

    class TopicResponse : public JsonResponse
    {
    public:
        using ptr = std::shared_ptr<TopicResponse>;
    };

    class ServiceResponse : public JsonResponse
    {
    public:
        using ptr = std::shared_ptr<ServiceResponse>;

        bool check() override
        {
            if (!JsonResponse::check())
            {
                return false;
            }
            if (_body[KEY_OPTYPE].isNull() || !_body[KEY_OPTYPE].isIntegral())
            {
                ELOG("Missing or invalid optype in ServiceResponse!");
                return false;
            }
            if (_body[KEY_OPTYPE].asInt() == static_cast<int>(ServiceOptype::SERVICE_DISCOVER) &&
                rcode() == RCode::RCODE_OK)
            {
                if (_body[KEY_METHOD].isNull() || !_body[KEY_METHOD].isString() ||
                    _body[KEY_HOST].isNull() || !_body[KEY_HOST].isArray())
                {
                    ELOG("Invalid discover fields in ServiceResponse!");
                    return false;
                }
                const Json::Value &hosts_arr = _body[KEY_HOST];
                for (Json::ArrayIndex i = 0; i < hosts_arr.size(); ++i)
                {
                    const Json::Value &item = hosts_arr[i];
                    if (!item.isObject() ||
                        item[KEY_HOST_IP].isNull() || !item[KEY_HOST_IP].isString() ||
                        item[KEY_HOST_PORT].isNull() || !item[KEY_HOST_PORT].isIntegral())
                    {
                        ELOG("Invalid host entry at index %u in ServiceResponse!", static_cast<unsigned>(i));
                        return false;
                    }
                }
            }
            return true;
        }

        ServiceOptype optype() const
        {
            return static_cast<ServiceOptype>(_body[KEY_OPTYPE].asInt());
        }

        void setOptype(ServiceOptype optype)
        {
            _body[KEY_OPTYPE] = static_cast<int>(optype);
        }

        std::string method() const
        {
            return _body[KEY_METHOD].asString();
        }

        void setMethod(const std::string &method)
        {
            _body[KEY_METHOD] = method;
        }

        void setHosts(const std::vector<Address> &addrs)
        {
            _body[KEY_HOST] = Json::Value(Json::arrayValue);
            for (const auto &addr : addrs)
            {
                Json::Value val;
                val[KEY_HOST_IP] = addr.first;
                val[KEY_HOST_PORT] = addr.second;
                _body[KEY_HOST].append(val);
            }
        }

        std::vector<Address> hosts() const
        {
            std::vector<Address> addrs;
            Json::ArrayIndex sz = _body[KEY_HOST].size();
            addrs.reserve(sz);
            for (Json::ArrayIndex i = 0; i < sz; ++i)
            {
                addrs.emplace_back(_body[KEY_HOST][i][KEY_HOST_IP].asString(),
                                   _body[KEY_HOST][i][KEY_HOST_PORT].asInt());
            }
            return addrs;
        }
    };

    class HeartbeatRequest : public JsonRequest
    {
    public:
        using ptr = std::shared_ptr<HeartbeatRequest>;

        bool check() override
        {
            return true;
        }

        int64_t timestamp() const
        {
            return _body[KEY_TIMESTAMP].isIntegral() ? _body[KEY_TIMESTAMP].asInt64() : 0;
        }

        void setTimestamp(int64_t ts)
        {
            _body[KEY_TIMESTAMP] = static_cast<Json::Int64>(ts);
        }
    };

    class HeartbeatResponse : public JsonResponse
    {
    public:
        using ptr = std::shared_ptr<HeartbeatResponse>;

        int64_t timestamp() const
        {
            return _body[KEY_TIMESTAMP].isIntegral() ? _body[KEY_TIMESTAMP].asInt64() : 0;
        }

        void setTimestamp(int64_t ts)
        {
            _body[KEY_TIMESTAMP] = static_cast<Json::Int64>(ts);
        }
    };

    class MessageFactory
    {
    public:
        static BaseMessage::ptr create(MType mtype)
        {
            switch (mtype)
            {
            case MType::REQ_RPC:
                return std::make_shared<RpcRequest>();
            case MType::RSP_RPC:
                return std::make_shared<RpcResponse>();
            case MType::REQ_TOPIC:
                return std::make_shared<TopicRequest>();
            case MType::RSP_TOPIC:
                return std::make_shared<TopicResponse>();
            case MType::REQ_SERVICE:
                return std::make_shared<ServiceRequest>();
            case MType::RSP_SERVICE:
                return std::make_shared<ServiceResponse>();
            case MType::REQ_HEARTBEAT:
                return std::make_shared<HeartbeatRequest>();
            case MType::RSP_HEARTBEAT:
                return std::make_shared<HeartbeatResponse>();
            default:
                ELOG("Unknown message type: %d", static_cast<int>(mtype));
                return nullptr;
            }
        }

        template <typename T, typename... Args>
        static std::shared_ptr<T> create(Args &&...args)
        {
            return std::make_shared<T>(std::forward<Args>(args)...);
        }
    };
} // namespace rpc
